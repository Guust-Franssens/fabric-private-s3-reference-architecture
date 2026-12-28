"""Exercise the gateway forwarder bootstrap without modifying the host."""

# pylint: disable=too-many-lines
import base64
import copy
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
from types import SimpleNamespace
from typing import Any

import pytest

from scripts import deploy_lab

ROOT = Path(__file__).resolve().parents[1]
BOOTSTRAP = ROOT / "infra" / "configure_gateway.ps1"
TEMPLATE = ROOT / "infra" / "main.bicep"

MOCKS = r"""
$ErrorActionPreference = 'Stop'
$config = $env:GATEWAY_TEST_SCENARIO | ConvertFrom-Json
$global:events = [System.Collections.Generic.List[string]]::new()
$global:proxies = [System.Collections.Generic.List[string]]::new()
$global:localRules = [System.Collections.Generic.List[object]]::new()
$global:activeRules = [System.Collections.Generic.List[object]]::new()
$global:serviceMode = if ($config.initial_service_mode) { $config.initial_service_mode } else { 'Manual' }
$global:serviceState = if ($config.initial_service_state) { $config.initial_service_state } else { 'Running' }
$global:showCount = 0
foreach ($item in $config.proxies) { $global:proxies.Add($item) }
foreach ($item in $config.local_rules) { $global:localRules.Add($item) }
foreach ($item in $config.active_rules) { $global:activeRules.Add($item) }

function Set-Service {
    param([string] $Name, [string] $StartupType)
    if ($Name -ne 'iphlpsvc' -or $StartupType -notin @('Automatic', 'Manual', 'Disabled')) {
        throw 'Unexpected service change'
    }
    $global:events.Add('set-service')
    if (-not ($config.restore_mode_without_effect -and $StartupType -ne 'Automatic')) {
        $global:serviceMode = if ($StartupType -eq 'Automatic') { 'Auto' } else { $StartupType }
    }
    if ($config.proxy_on_set -and $StartupType -eq 'Automatic') { $global:proxies.Add($config.proxy_on_set) }
    if ($config.set_service_error_after_write -and $StartupType -eq 'Automatic') { throw 'Set service failed' }
}
function Start-Service {
    param([string] $Name)
    if ($Name -ne 'iphlpsvc') { throw 'Unexpected service start' }
    $global:events.Add('start-service')
    $global:serviceState = 'Running'
    if ($config.start_service_error_after_write) { throw 'Start service failed' }
    if ($config.block_on_start -and -not $global:injectedBlock) {
        $global:activeRules.Add($config.block_on_start)
        $global:injectedBlock = $true
    }
    if ($config.proxies_on_start) {
        $global:proxies.Clear()
        foreach ($item in $config.proxies_on_start) { $global:proxies.Add($item) }
    }
    if ($config.clear_proxy_on_start) { $global:proxies.Clear() }
    if ($config.service_mode_on_start) { $global:serviceMode = $config.service_mode_on_start }
    if ($config.profile_on_start) { $config.profiles = $config.profile_on_start }
}
function Stop-Service {
    param([string] $Name)
    if ($Name -ne 'iphlpsvc') { throw 'Unexpected service stop' }
    $global:events.Add('stop-service')
    if (-not $config.stop_without_effect) { $global:serviceState = 'Stopped' }
}
function netsh {
    $global:LASTEXITCODE = 0
    $operation = $args[0..3] -join ' '
    if ($operation -eq 'interface portproxy show all') {
        $global:showCount++
        if ($config.change_proxy_on_show -and $global:showCount -eq $config.change_proxy_on_show.count) {
            for ($i = $global:proxies.Count - 1; $i -ge 0; $i--) {
                if ($global:proxies[$i] -match '^\s*0\.0\.0\.0\s+9000\s+') { $global:proxies.RemoveAt($i) }
            }
            $global:proxies.Add($config.change_proxy_on_show.value)
        }
        if ($config.lose_listener_on_show -and $global:showCount -eq $config.lose_listener_on_show) {
            $global:listenerGone = $true
        }
        if ($config.show_error -or ($config.show_error_after_first -and $global:showCount -gt 1)) {
            $global:LASTEXITCODE = 5; return
        }
        return $global:proxies.ToArray()
    }
    if ($operation -eq 'interface portproxy delete v4tov4') {
        $global:events.Add('delete-proxy')
        if (($args[4..($args.Count - 1)] -join ' ') -notmatch '^listenaddress=0\.0\.0\.0 listenport=(9000|8181)$') {
            throw 'Unexpected proxy deletion'
        }
        $port = $Matches[1]
        if ($config.delete_without_effect) { return }
        for ($i = $global:proxies.Count - 1; $i -ge 0; $i--) {
            if ($global:proxies[$i] -match "^\s*0\.0\.0\.0\s+$port\s+") { $global:proxies.RemoveAt($i) }
        }
        return
    }
    if ($operation -ne 'interface portproxy add v4tov4') { throw 'Unexpected netsh operation' }
    $global:events.Add('add-proxy')
    if ($config.add_error) { $global:LASTEXITCODE = 5; return }
    $options = @{}
    foreach ($arg in $args[4..($args.Count - 1)]) {
        $key, $value = $arg -split '=', 2
        $options[$key] = $value
    }
    $global:proxies.Add(('{0} {1} {2} {3}' -f $options.listenaddress, $options.listenport,
        $options.connectaddress, $options.connectport))
    if ($config.add_error_after_write) { $global:LASTEXITCODE = 5; return }
    if ($config.proxy_on_add) {
        $global:proxies.Clear()
        $global:proxies.Add($config.proxy_on_add)
    }
}
function Get-NetFirewallRule {
    param([string] $PolicyStore)
    if ($config.firewall_error) { throw 'Simulated firewall lookup failure' }
    if ($PolicyStore -eq 'PersistentStore') { return $global:localRules.ToArray() }
    if ($PolicyStore -eq 'ActiveStore') { return $global:activeRules.ToArray() }
    throw 'Unexpected firewall policy store'
}
function Get-NetFirewallProfile {
    param([string] $PolicyStore)
    if ($PolicyStore -ne 'ActiveStore') { throw 'Unexpected firewall profile store' }
    return $config.profiles
}
function Get-NetFirewallPortFilter { param($AssociatedNetFirewallRule)
    return $AssociatedNetFirewallRule.Port
}
function Get-NetFirewallAddressFilter { param($AssociatedNetFirewallRule)
    return $AssociatedNetFirewallRule.Address
}
function Get-NetFirewallApplicationFilter { param($AssociatedNetFirewallRule)
    return $AssociatedNetFirewallRule.Application
}
function Get-NetFirewallServiceFilter { param($AssociatedNetFirewallRule)
    return $AssociatedNetFirewallRule.ServiceFilter
}
function Get-NetFirewallInterfaceFilter { param($AssociatedNetFirewallRule)
    return $AssociatedNetFirewallRule.Interface
}
function Get-NetFirewallInterfaceTypeFilter { param($AssociatedNetFirewallRule)
    return $AssociatedNetFirewallRule.InterfaceTypeFilter
}
function Get-NetFirewallSecurityFilter { param($AssociatedNetFirewallRule)
    return $AssociatedNetFirewallRule.Security
}
function Get-CimInstance {
    param($ClassName, $Filter)
    if ($config.service_error) { throw 'Simulated service lookup failure' }
    return [pscustomobject]@{ State = $global:serviceState; ProcessId = 42; StartMode = $global:serviceMode }
}
function Get-NetTCPConnection {
    param($State)
    $global:events.Add('check-listener')
    if ($config.listener_error) { throw 'Simulated listener lookup failure' }
    if ($config.no_listener -or $global:listenerGone) { return @() }
    $owner = if ($config.wrong_owner) { 43 } else { 42 }
    $address = if ($config.specific_listener) { '127.0.0.1' } else { '0.0.0.0' }
    [pscustomobject]@{ LocalAddress = $address; LocalPort = 9000; State = 'Listen'; OwningProcess = $owner }
    if ($config.polaris -and -not $config.polaris_listener_missing) {
        [pscustomobject]@{ LocalAddress = $address; LocalPort = 8181; State = 'Listen'; OwningProcess = $owner }
    }
}
function Start-Sleep { param($Seconds) }
function New-NetFirewallRule {
    param($Name, $DisplayName, $Description, $Direction, $Action, $Protocol, $LocalPort, [string[]] $RemoteAddress)
    $global:events.Add('add-firewall')
    if ($config.new_rule_error) { throw 'Simulated firewall creation failure' }
    $rule = [pscustomobject]@{
        Name = $Name; InstanceID = $Name; DisplayName = $DisplayName; Description = $Description; Group = ''
        Enabled = 'True'; Profile = 'Any'; Platform = @(); Direction = $Direction; Action = $Action
        RemoteDynamicKeywordAddresses = @()
        EdgeTraversalPolicy = 'Block'; LooseSourceMapping = $false; LocalOnlyMapping = $false; Owner = ''
        Port = [pscustomobject]@{
            Protocol = $Protocol; LocalPort = $LocalPort; RemotePort = 'Any'; IcmpType = 'Any'; DynamicTarget = 'Any'
        }
        Address = [pscustomobject]@{ LocalAddress = 'Any'; RemoteAddress = $RemoteAddress }
        Application = [pscustomobject]@{ Program = 'Any'; Package = 'Any' }
        ServiceFilter = [pscustomobject]@{ Service = 'Any' }
        Interface = [pscustomobject]@{ InterfaceAlias = 'Any' }
        InterfaceTypeFilter = [pscustomobject]@{ InterfaceType = 'Any' }
        Security = [pscustomobject]@{
            Authentication = 'NotRequired'; Encryption = 'NotRequired'; OverrideBlockRules = $false
            LocalUser = 'Any'; RemoteUser = 'Any'; RemoteMachine = 'Any'
        }
    }
    $global:localRules.Add($rule)
    if (-not $config.suppress_active_rule) {
        $effective = $rule
        if ($config.conflicting_active_rule) {
            $effective = $rule.PSObject.Copy()
            $effective.Action = 'Block'
        }
        $global:activeRules.Add($effective)
    }
    if ($config.add_dynamic_block_on_create) { $global:activeRules.Add($config.add_dynamic_block_on_create) }
    if ($config.add_allow_on_create) { $global:activeRules.Add($config.add_allow_on_create) }
    if ($config.change_created_rule) { $rule.Description = 'changed by another actor' }
    if ($config.replace_same_name) {
        $replacement = $rule.PSObject.Copy()
        $replacement.Description = ''
        $replacement | Add-Member -NotePropertyName 'OtherActorReplacement' -NotePropertyValue $true
        $global:localRules.Clear()
        $global:localRules.Add($replacement)
        for ($i = 0; $i -lt $global:activeRules.Count; $i++) {
            if ($global:activeRules[$i].Name -eq $Name) { $global:activeRules[$i] = $replacement }
        }
    }
    if ($config.new_rule_error_after_write) { throw 'Firewall creation failed after write' }
    return $rule
}
function Remove-NetFirewallRule {
    param($InputObject)
    if ($InputObject.InstanceID -ne 'inventory-private-s3-forwarder') { throw 'Unexpected firewall removal' }
    $global:events.Add('remove-firewall')
    if ($config.remove_rule_error) { throw 'Simulated firewall removal failure' }
    for ($i = $global:localRules.Count - 1; $i -ge 0; $i--) {
        if (-not $config.remove_local_without_effect -and
            $global:localRules[$i].InstanceID -eq $InputObject.InstanceID) { $global:localRules.RemoveAt($i) }
    }
    for ($i = $global:activeRules.Count - 1; $i -ge 0; $i--) {
        if (-not $config.remove_active_without_effect -and
            $global:activeRules[$i].InstanceID -eq $InputObject.InstanceID) { $global:activeRules.RemoveAt($i) }
    }
}

$expectedMocks = $env:GATEWAY_EXPECTED_MOCKS | ConvertFrom-Json
$sha = [Security.Cryptography.SHA256]::Create()
foreach ($name in $expectedMocks.PSObject.Properties.Name) {
    $command = Get-Command $name -ErrorAction SilentlyContinue
    if ($null -eq $command -or $command.CommandType -ne 'Function') { throw "Missing safety mock: $name" }
    $bytes = [Text.Encoding]::UTF8.GetBytes($command.ScriptBlock.ToString())
    $hash = [BitConverter]::ToString($sha.ComputeHash($bytes)).Replace('-', '')
    if ($hash -cne $expectedMocks.$name) {
        throw "Missing safety mock: $name"
    }
}
$results = [System.Collections.Generic.List[object]]::new()
$encoded = if ($config.polaris) { $env:GATEWAY_POLARIS_SCRIPT } else {
    [Convert]::ToBase64String([IO.File]::ReadAllBytes($env:GATEWAY_TEST_SCRIPT))
}
$content = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($encoded))
$bootstrap = [ScriptBlock]::Create($content)
for ($i = 0; $i -lt $config.attempts; $i++) {
    try {
        $inboundReview = if ($config.allow_existing_inbound) { 'allow-existing' } else { 'strict' }
        $output = @(& $bootstrap -DestinationIp '10.76.1.5' -InboundReview $inboundReview)
        $results.Add([pscustomobject]@{ ok = $true; output = ($output -join "`n"); error = '' })
    } catch {
        $results.Add([pscustomobject]@{ ok = $false; output = ''; error = $_.Exception.Message })
    }
}
[ordered]@{
    attempts = @($results.ToArray())
    events = @($global:events.ToArray())
    proxies = @($global:proxies.ToArray())
    local_rules = @($global:localRules.ToArray())
    active_rules = @($global:activeRules.ToArray())
    service_mode = $global:serviceMode
    service_state = $global:serviceState
} | ConvertTo-Json -Depth 15 -Compress
"""

# Keep the intended fingerprints independent of the definitions being checked.
MOCK_FINGERPRINTS = {
    "Set-Service": "D2333F5F34320BD2B5AD95FB2831138B6F915AB20C4E2D130806C21C6C251A34",
    "Start-Service": "E7C571243A422323DC26453597E21667EBD37AEDA4C7C0892369503FDEDD2F39",
    "Stop-Service": "43E8A80D99386C1726F3601FF15EAEA87B37ED539B0A72E519EEC74BEF648B04",
    "netsh": "9CD3DD147F776AE2072617F6FF295DB0CF4A43EFEA868BA03ECFD53BDA43538A",
    "Get-NetFirewallRule": "F50D267F8AB0B634007190CF3458BE0BD6F94B8762523E4DF55DA125F9876C30",
    "Get-NetFirewallProfile": "E0BB6D3ED3A4402EB433188F3F4326C0AA79EF1B487E9FCFF58D0F95E9575C0A",
    "Get-NetFirewallPortFilter": "8EAE958174D9C5AC9A93BFD1D7FF044D81AEF533FA70077AE65DEEF3B9DBC4E5",
    "Get-NetFirewallAddressFilter": "2CA924314641CADD4781D4AD57FBBADB753D460F7A94B30FF693AF2161AC74B2",
    "Get-NetFirewallApplicationFilter": "B6FBBB4CD7ABB2D251252BD676E44DD99D2F49D0CB35CE1BCE19DC17304C278A",
    "Get-NetFirewallServiceFilter": "483E5572EE081B68A0AE434FE714AC8C1710FA48CCF437CC4ECED383331F4300",
    "Get-NetFirewallInterfaceFilter": "02A2F732047B59CC33D57A72025B0E191379AB7521725289BFFC17BF231EE843",
    "Get-NetFirewallInterfaceTypeFilter": "B8383A38AB7E1709C9394F1398943184F5CC3F7537F9592F641AB889B672100E",
    "Get-NetFirewallSecurityFilter": "A42A1D1D231478335E0EE18BE717F672EA58612FFB0E4D650D83FDB97053118B",
    "Get-CimInstance": "F0A832A07EB5B4E542206BA6C1EEB912B7423988A9695E35CAED593CBF8E729E",
    "Get-NetTCPConnection": "0EF7A35F6CC17D147FE73C6317594C5A60CC1A77E7A7FA647BF30FF8BBBA9BE0",
    "Start-Sleep": "73C34F8FD0F39F507C1D6FC61C36881DE0A7079691133A9E3FCC49697ED84A80",
    "New-NetFirewallRule": "A21DC7456D9FF6A7342D8F1FD2B930826804CC91FD0BE398FFBF43BEA3079842",
    "Remove-NetFirewallRule": "E1DCD14249FCF1AD611D3F7128516FE94F38258A822B30063D8377F0C5E7D77B",
}
MOCK_DEFINITION = re.compile(r"(?ms)^function ([\w-]+) \{(.*?)\}(?=\n(?:function |\n\$expectedMocks))")
_mock_definitions = MOCK_DEFINITION.findall(MOCKS)
if len(_mock_definitions) != len(MOCK_FINGERPRINTS) or {name for name, _ in _mock_definitions} != set(
    MOCK_FINGERPRINTS
):
    raise RuntimeError("Safety mock definitions do not match the required commands")
_EXPECTED_MOCKS = json.dumps(MOCK_FINGERPRINTS)


@pytest.fixture(name="powershell", params=["pwsh", "powershell"])
def _powershell_fixture(request: pytest.FixtureRequest) -> str:
    """Run on PowerShell Core and, where available, Windows PowerShell 5.1."""
    executable = shutil.which(request.param)
    if executable is None:
        pytest.skip(f"{request.param} is not installed")
    return executable


def _rule() -> dict[str, Any]:
    return {
        "Name": "inventory-private-s3-forwarder",
        "DisplayName": "Inventory private S3 forwarding",
        "Description": "",
        "Group": "",
        "Enabled": "True",
        "Profile": "Any",
        "Platform": [],
        "Direction": "Inbound",
        "Action": "Allow",
        "RemoteDynamicKeywordAddresses": [],
        "EdgeTraversalPolicy": "Block",
        "LooseSourceMapping": False,
        "LocalOnlyMapping": False,
        "Owner": "",
        "Port": {
            "Protocol": "TCP",
            "LocalPort": "9000",
            "RemotePort": "Any",
            "IcmpType": "Any",
            "DynamicTarget": "Any",
        },
        "Address": {"LocalAddress": "Any", "RemoteAddress": ["10.76.2.0/24", "168.63.129.16"]},
        "Application": {"Program": "Any", "Package": "Any"},
        "ServiceFilter": {"Service": "Any"},
        "Interface": {"InterfaceAlias": "Any"},
        "InterfaceTypeFilter": {"InterfaceType": "Any"},
        "Security": {
            "Authentication": "NotRequired",
            "Encryption": "NotRequired",
            "OverrideBlockRules": False,
            "LocalUser": "Any",
            "RemoteUser": "Any",
            "RemoteMachine": "Any",
        },
    }


def _invoke(powershell: str, script: str, scenario: dict[str, Any]) -> subprocess.CompletedProcess[str]:
    profiles = [
        {
            "Name": name,
            "Enabled": "True",
            "DefaultOutboundAction": "Allow",
            "DefaultInboundAction": "Block",
            "AllowInboundRules": "True",
        }
        for name in ("Domain", "Private", "Public")
    ]
    environment = {
        **os.environ,
        "GATEWAY_TEST_SCRIPT": str(BOOTSTRAP),
        "GATEWAY_TEST_SCENARIO": json.dumps({"profiles": profiles, **scenario}),
        "GATEWAY_EXPECTED_MOCKS": _EXPECTED_MOCKS,
    }
    if scenario.get("polaris"):
        lab = SimpleNamespace(polaris_fqdn="polaris.example.test")
        source = deploy_lab._forwarder_source(lab)  # pylint: disable=protected-access
        environment["GATEWAY_POLARIS_SCRIPT"] = base64.b64encode(source.encode()).decode("ascii")
    command = base64.b64encode(script.encode("utf-16le")).decode("ascii")
    return subprocess.run(
        [powershell, "-NoProfile", "-NonInteractive", "-EncodedCommand", command],
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=45,
    )


def _run(powershell: str, **scenario: Any) -> dict[str, Any]:
    config = {"attempts": 1, "proxies": [], "local_rules": [], "active_rules": [], **scenario}
    result = _invoke(powershell, MOCKS, config)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def test_safety_gate_accepts_intended_mocks(powershell: str) -> None:
    """Run only the preflight, without loading or invoking the bootstrap."""
    prefix = MOCKS.split("$results = ", 1)[0]
    assert "$env:GATEWAY_TEST_SCRIPT" not in prefix
    assert "$bootstrap" not in prefix
    result = _invoke(powershell, prefix, {"proxies": [], "local_rules": [], "active_rules": []})
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    "name", ["Set-Service", "Start-Service", "Stop-Service", "netsh", "New-NetFirewallRule", "Remove-NetFirewallRule"]
)
@pytest.mark.parametrize("replacement", ["missing", "wrong-function"])
def test_safety_gate_rejects_missing_or_wrong_mocks(powershell: str, name: str, replacement: str) -> None:
    """Preflight only: absent commands and unrelated functions cannot pass the gate."""
    prefix = MOCKS.split("$results = ", 1)[0]
    assert "$env:GATEWAY_TEST_SCRIPT" not in prefix
    assert "$bootstrap" not in prefix
    definitions = list(MOCK_DEFINITION.finditer(prefix))
    selected = [match for match in definitions if match.group(1) == name]
    assert len(selected) == 1
    match = selected[0]
    substitute = "" if replacement == "missing" else f"function {name} {{ throw 'wrong function' }}"
    prefix = prefix[: match.start()] + substitute + prefix[match.end() :]
    scenario = {"proxies": [], "local_rules": [], "active_rules": []}
    result = _invoke(powershell, prefix, scenario)
    assert result.returncode != 0, result.stdout
    assert f"Missing safety mock: {name}" in result.stderr


def test_creation_and_rerun_preserve_unrelated_rules(powershell: str) -> None:
    """A second execution reuses the created rules and never edits unrelated entries."""
    unrelated_rule = _rule()
    unrelated_rule.update(Name="unrelated", Marker="keep")
    unrelated_rule["Port"]["LocalPort"] = "8080"
    unrelated_proxy = "127.0.0.1 8080 10.76.1.6 8080"
    result = _run(
        powershell,
        attempts=2,
        proxies=[unrelated_proxy],
        local_rules=[unrelated_rule],
        active_rules=[unrelated_rule],
    )
    assert [attempt["ok"] for attempt in result["attempts"]] == [True, True]
    assert result["events"].count("add-proxy") == 1
    assert result["events"].count("add-firewall") == 1
    assert result["proxies"] == [unrelated_proxy, "0.0.0.0 9000 10.76.1.5 9000"]
    assert result["local_rules"][0] == unrelated_rule
    assert "install and register" in result["attempts"][1]["output"]
    assert "end-to-end connectivity is not verified" in result["attempts"][1]["output"].lower()


def test_polaris_forwarder_adds_a_separate_scoped_listener(powershell: str) -> None:
    """Only the opted-in v2 script adds a second, independently scoped forwarding rule."""
    result = _run(powershell, polaris=True, attempts=2)
    assert [attempt["ok"] for attempt in result["attempts"]] == [True, True], result["attempts"]
    assert result["proxies"] == ["0.0.0.0 9000 10.76.1.5 9000", "0.0.0.0 8181 10.76.1.5 8181"]
    assert result["events"].count("add-proxy") == 2
    assert [(rule["Name"], rule["Port"]["LocalPort"]) for rule in result["local_rules"]] == [
        ("inventory-private-s3-forwarder", 9000),
        ("inventory-private-polaris-forwarder", 8181),
    ]
    assert all(rule["Address"]["RemoteAddress"] == ["10.76.2.0/24", "168.63.129.16"] for rule in result["local_rules"])


def test_missing_polaris_listener_preserves_the_s3_mapping(powershell: str) -> None:
    """A missing live 8181 listener must fail and roll back just the 8181 mapping."""
    result = _run(powershell, polaris=True, polaris_listener_missing=True)
    assert not result["attempts"][0]["ok"]
    assert "no verified wildcard TCP listener on port 8181" in result["attempts"][0]["error"]
    assert result["proxies"] == ["0.0.0.0 9000 10.76.1.5 9000"]
    assert [rule["Name"] for rule in result["local_rules"]] == ["inventory-private-s3-forwarder"]


def test_matching_existing_rules_are_reused(powershell: str) -> None:
    """Equivalent address representations and reversed address order are accepted."""
    rule = _rule()
    rule["Port"]["Protocol"] = "6"
    rule["Address"]["RemoteAddress"] = ["168.63.129.16/32", "10.76.2.0/255.255.255.0"]
    result = _run(
        powershell,
        proxies=["0.0.0.0 9000 10.76.1.5 9000"],
        local_rules=[rule],
        active_rules=[rule],
    )
    assert result["attempts"][0]["ok"], result["attempts"][0]["error"]
    assert "add-proxy" not in result["events"]
    assert "add-firewall" not in result["events"]
    assert result["local_rules"] == [rule]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        (("Enabled",), "False"),
        (("Action",), "Block"),
        (("Profile",), "Public"),
        (("Port", "Protocol"), "UDP"),
        (("Port", "LocalPort"), "9001"),
        (("Address", "RemoteAddress"), ["Any"]),
        (("Address", "RemoteAddress"), ["10.76.2.0/24", "168.63.129.16", "10.0.0.0/8"]),
        (("Application", "Program"), r"C:\other.exe"),
        (("InterfaceTypeFilter", "InterfaceType"), "Wireless"),
        (("Security", "OverrideBlockRules"), True),
        (("RemoteDynamicKeywordAddresses",), ["{different-keyword}"]),
    ],
)
def test_conflicting_firewall_rules_fail_before_changes(powershell: str, field: tuple[str, ...], value: object) -> None:
    """A rule with the target name but different conditions must never be adopted."""
    rule = _rule()
    target = rule
    for key in field[:-1]:
        target = target[key]
    target[field[-1]] = value
    result = _run(powershell, local_rules=[rule], active_rules=[rule])
    assert not result["attempts"][0]["ok"]
    assert "conflict" in result["attempts"][0]["error"].lower()
    assert result["events"] == []
    assert result["proxies"] == []
    assert result["local_rules"] == [rule]


def test_active_policy_conflict_is_not_overridden(powershell: str) -> None:
    """A conflicting effective policy is rejected even when the persistent rule matches."""
    local_rule = _rule()
    active_rule = copy.deepcopy(local_rule)
    active_rule["Address"]["RemoteAddress"] = ["Any"]
    result = _run(powershell, local_rules=[local_rule], active_rules=[active_rule])
    assert not result["attempts"][0]["ok"]
    assert "RemoteAddress" in result["attempts"][0]["error"]
    assert result["events"] == []
    assert result["local_rules"] == [local_rule]
    assert result["active_rules"] == [active_rule]


def test_external_policy_rule_is_not_adopted(powershell: str) -> None:
    """A same-name rule outside the local policy store is not shadowed."""
    result = _run(powershell, active_rules=[_rule()])
    assert not result["attempts"][0]["ok"]
    assert "local and active policy" in result["attempts"][0]["error"]
    assert result["events"] == []


def test_inactive_local_rule_is_not_reported_ready(powershell: str) -> None:
    """A persistent rule absent from the effective policy cannot open the port."""
    rule = _rule()
    result = _run(powershell, local_rules=[rule])
    assert not result["attempts"][0]["ok"]
    assert "local and active policy" in result["attempts"][0]["error"]
    assert result["events"] == []
    assert result["local_rules"] == [rule]


@pytest.mark.parametrize("failure", ["suppress_active_rule", "conflicting_active_rule"])
def test_new_rule_must_be_effective(powershell: str, failure: str) -> None:
    """A newly created rule must appear unchanged in effective policy."""
    result = _run(powershell, **{failure: True})
    assert not result["attempts"][0]["ok"]
    assert result["attempts"][0]["error"]
    assert result["attempts"][0]["output"] == ""


@pytest.mark.parametrize(
    "proxies",
    [
        ["0.0.0.0 9000 10.76.1.7 9000"],
        ["10.76.1.4 9000 10.76.1.5 9000"],
        ["0.0.0.0 9000 ::1 9000"],
        ["0.0.0.0 9000 10.76.1.5 9000", "10.76.1.4 9000 10.76.1.7 9000"],
    ],
)
def test_conflicting_forwarders_are_never_changed(powershell: str, proxies: list[str]) -> None:
    """Any competing listener on the wildcard port is left untouched."""
    result = _run(powershell, proxies=proxies)
    assert not result["attempts"][0]["ok"]
    assert result["events"] == []
    assert result["proxies"] == proxies
    assert result["local_rules"] == []


@pytest.mark.parametrize("failure", ["show_error", "firewall_error", "missing_filter"])
def test_unknown_rule_state_fails_closed(powershell: str, failure: str) -> None:
    """Failed or incomplete inspections never cause a new proxy or firewall rule."""
    scenario: dict[str, Any] = {failure: True}
    if failure == "missing_filter":
        rule = _rule()
        rule["Port"] = None
        scenario = {"local_rules": [rule], "active_rules": [rule]}
    result = _run(powershell, **scenario)
    assert not result["attempts"][0]["ok"]
    assert result["events"] == []
    assert result["proxies"] == []


@pytest.mark.parametrize("failure", ["add_error", "new_rule_error"])
def test_mutation_failures_are_reported(powershell: str, failure: str) -> None:
    """A failed operation cannot be reported as a successful bootstrap."""
    result = _run(powershell, **{failure: True})
    assert not result["attempts"][0]["ok"]
    assert result["attempts"][0]["error"]
    assert result["attempts"][0]["output"] == ""


def test_conflict_message_does_not_echo_rule_contents(powershell: str) -> None:
    """Extension-visible errors identify fields, not potentially sensitive values."""
    rule = _rule()
    rule["Description"] = "sensitive-rule-content"
    result = _run(powershell, local_rules=[rule], active_rules=[rule])
    assert not result["attempts"][0]["ok"]
    assert "sensitive-rule-content" not in result["attempts"][0]["error"]


@pytest.mark.parametrize(
    ("protocol", "port", "remote", "blocked"),
    [
        ("TCP", "9000", "10.76.2.128/25", True),
        ("Any", "8999-9001", "168.63.129.16", True),
        ("6", ["22", "9000"], "10.76.2.2-10.76.2.3", True),
        ("TCP", "9000", "LocalSubnet", True),
        ("TCP", "9000", "10.76.2.0/255.255.255.0", True),
        ("TCP", "9000", "168.63.129.0/24", True),
        ("TCP", "unknown", "Any", True),
        ("TCP", "9001", "Any", False),
        ("UDP", "9000", "Any", False),
        ("TCP", "9000", "10.77.0.0/16", False),
    ],
)
def test_active_block_overlap(
    powershell: str, protocol: str, port: str | list[str], remote: str, blocked: bool
) -> None:
    """Block rules must be considered without modifying unrelated policy."""
    rule = _rule()
    rule["Name"] = "unrelated-block"
    rule["Action"] = "Block"
    rule["Port"]["Protocol"] = protocol
    rule["Port"]["LocalPort"] = port
    rule["Address"]["RemoteAddress"] = [remote]
    result = _run(powershell, attempts=2, active_rules=[rule])
    assert [attempt["ok"] for attempt in result["attempts"]] == [not blocked, not blocked]
    assert result["active_rules"][0] == rule
    if blocked:
        assert all("block" in attempt["error"].lower() for attempt in result["attempts"])
        assert result["events"] == []


@pytest.mark.parametrize(
    ("remote_port", "remote", "dynamic", "blocked"),
    [
        ("9000", "10.76.1.5", [], True),
        ("8999-9001", "10.76.1.0/24", [], True),
        ("9000", "10.76.1.6", [], False),
        ("9001", "10.76.1.5", ["unresolved"], False),
        ("9000", "10.76.1.6", ["unresolved"], True),
        ("9000", "LocalSubnet", [], True),
    ],
)
def test_outbound_block_overlap(
    powershell: str, remote_port: str, remote: str, dynamic: list[str], blocked: bool
) -> None:
    """Outbound destination port and address, not the ephemeral source port, determine overlap."""
    rule = _rule()
    rule.update(Name="outbound-block", Direction="Outbound", Action="Block", RemoteDynamicKeywordAddresses=dynamic)
    rule["Port"].update(LocalPort="12345", RemotePort=remote_port)
    rule["Address"].update(LocalAddress="10.77.0.1", RemoteAddress=[remote])
    result = _run(powershell, attempts=2, active_rules=[rule])
    assert [attempt["ok"] for attempt in result["attempts"]] == [not blocked, not blocked]
    assert result["active_rules"][0] == rule
    if blocked:
        assert all("block" in attempt["error"].lower() for attempt in result["attempts"])
        assert result["events"] == []


def test_application_scoped_block_is_conservatively_rejected(powershell: str) -> None:
    """An unverified executable scope cannot safely establish that the rule is unrelated."""
    rule = _rule()
    rule.update(Name="application-block", Action="Block")
    rule["Application"]["Program"] = r"C:\unrelated.exe"
    result = _run(powershell, active_rules=[rule])
    assert not result["attempts"][0]["ok"]
    assert "application-scoped" in result["attempts"][0]["error"]
    assert result["active_rules"] == [rule]
    assert result["events"] == []


@pytest.mark.parametrize("value", ["Block", "NotConfigured", None])
def test_outbound_default_must_be_known_allow(powershell: str, value: str | None) -> None:
    """Unknown or blocking defaults cannot establish outbound reachability."""
    profiles = [
        {
            "Name": name,
            "Enabled": "True",
            "DefaultOutboundAction": value if name == "Public" else "Allow",
            "DefaultInboundAction": "Block",
            "AllowInboundRules": "True",
        }
        for name in ("Domain", "Private", "Public")
    ]
    result = _run(powershell, profiles=profiles)
    assert not result["attempts"][0]["ok"]
    assert "default outbound" in result["attempts"][0]["error"]
    assert result["events"] == []


@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("change", ["block", "profile"])
def test_policy_is_rechecked_after_service_start(powershell: str, existing: bool, change: str) -> None:
    """Policy changes during setup are caught on both creation and reuse paths."""
    block = _rule()
    block.update(Name="late-block", Action="Block")
    blocked_profiles = [
        {
            "Name": name,
            "Enabled": "True",
            "DefaultOutboundAction": "Block" if name == "Public" else "Allow",
            "DefaultInboundAction": "Block",
            "AllowInboundRules": "True",
        }
        for name in ("Domain", "Private", "Public")
    ]
    scenario: dict[str, Any] = (
        {"local_rules": [_rule()], "active_rules": [_rule()], "proxies": ["0.0.0.0 9000 10.76.1.5 9000"]}
        if existing
        else {}
    )
    scenario["block_on_start" if change == "block" else "profile_on_start"] = (
        block if change == "block" else blocked_profiles
    )
    result = _run(powershell, attempts=2, **scenario)
    assert [attempt["ok"] for attempt in result["attempts"]] == [False, False]
    assert all(("block" if change == "block" else "default outbound") in a["error"].lower() for a in result["attempts"])
    assert "check-listener" not in result["events"]


@pytest.mark.parametrize(
    ("inbound", "allow_rules", "allowed"),
    [
        ("Block", "False", False),
        ("Block", "NotConfigured", False),
        ("Block", None, False),
        ("NotConfigured", "False", False),
        (None, "False", False),
        ("Allow", "False", False),
        ("Block", "True", True),
    ],
)
def test_inbound_profile_effective_policy(
    powershell: str, inbound: str | None, allow_rules: str | None, allowed: bool
) -> None:
    """Only an enabled inbound allow policy with a blocking default enforces the restriction."""
    profiles = [
        {
            "Name": name,
            "Enabled": "True",
            "DefaultOutboundAction": "Allow",
            "DefaultInboundAction": inbound if name == "Public" else "Block",
            "AllowInboundRules": allow_rules if name == "Public" else "True",
        }
        for name in ("Domain", "Private", "Public")
    ]
    result = _run(powershell, profiles=profiles)
    assert result["attempts"][0]["ok"] == allowed, result["attempts"][0]["error"]
    if not allowed:
        assert "inbound" in result["attempts"][0]["error"].lower()
        assert result["events"] == []


@pytest.mark.parametrize("existing", [False, True])
def test_inbound_profile_rechecked_after_start(powershell: str, existing: bool) -> None:
    """A profile entering shields-up during startup is not reported as ready."""
    profiles = [
        {
            "Name": name,
            "Enabled": "True",
            "DefaultOutboundAction": "Allow",
            "DefaultInboundAction": "Block",
            "AllowInboundRules": "False",
        }
        for name in ("Domain", "Private", "Public")
    ]
    scenario = (
        {"local_rules": [_rule()], "active_rules": [_rule()], "proxies": ["0.0.0.0 9000 10.76.1.5 9000"]}
        if existing
        else {}
    )
    result = _run(powershell, attempts=2, profile_on_start=profiles, **scenario)
    assert [attempt["ok"] for attempt in result["attempts"]] == [False, False]
    assert all("inbound" in attempt["error"].lower() for attempt in result["attempts"])


@pytest.mark.parametrize(
    ("late_proxies", "clear"),
    [
        (["0.0.0.0 9000 10.76.1.7 9000"], False),
        (["0.0.0.0 9000 10.76.1.5 9000", "10.76.1.4 9000 10.76.1.7 9000"], False),
        ([], True),
    ],
)
def test_proxy_is_rechecked_after_service_start(powershell: str, late_proxies: list[str], clear: bool) -> None:
    """Changed or missing saved mappings must fail on the first attempt without overwriting them."""
    result = _run(
        powershell,
        attempts=2,
        proxies=["0.0.0.0 9000 10.76.1.5 9000"],
        local_rules=[_rule()],
        active_rules=[_rule()],
        proxies_on_start=late_proxies,
        clear_proxy_on_start=clear,
    )
    assert [attempt["ok"] for attempt in result["attempts"]] == ([False, True] if clear else [False, False])
    assert "forward" in result["attempts"][0]["error"].lower()
    if clear:
        assert result["proxies"] == ["0.0.0.0 9000 10.76.1.5 9000"]
        assert result["events"].count("add-proxy") == 1
    else:
        assert "forward" in result["attempts"][1]["error"].lower()
        assert result["proxies"] == late_proxies
        assert "add-proxy" not in result["events"]


def test_proxy_recheck_failure_is_reported(powershell: str) -> None:
    """A successful initial netsh read does not mask a later inspection failure."""
    result = _run(powershell, show_error_after_first=True)
    assert not result["attempts"][0]["ok"]
    assert "inspect" in result["attempts"][0]["error"].lower()


def test_new_proxy_is_rechecked_after_creation(powershell: str) -> None:
    """A changed destination during creation is not reported as the intended mapping."""
    changed = "0.0.0.0 9000 10.76.1.7 9000"
    result = _run(powershell, attempts=2, proxy_on_add=changed)
    assert [attempt["ok"] for attempt in result["attempts"]] == [False, False]
    assert result["proxies"] == [changed]
    assert result["events"].count("add-proxy") == 1
    assert all("conflict" in attempt["error"].lower() for attempt in result["attempts"])


@pytest.mark.parametrize("mode", ["Disabled", "Manual", "Unknown"])
def test_service_start_mode_is_rechecked(powershell: str, mode: str) -> None:
    """A running IP Helper with nonautomatic startup is not repeatably operational."""
    result = _run(powershell, attempts=2, service_mode_on_start=mode)
    assert [attempt["ok"] for attempt in result["attempts"]] == [False, False]
    assert "automatic" in result["attempts"][0]["error"].lower()
    assert "automatic" in result["attempts"][1]["error"].lower() or mode == "Unknown"
    assert result["service_mode"] == mode


@pytest.mark.parametrize(
    "dynamic",
    [
        ["{00000000-0000-0000-0000-000000000001}"],
        ["{00000000-0000-0000-0000-000000000001}", "{00000000-0000-0000-0000-000000000002}"],
        ["not-a-guid"],
        [""],
        "Any",
        None,
    ],
)
def test_dynamic_block_addresses_fail_closed(powershell: str, dynamic: object) -> None:
    """Dynamic references can overlap despite a disjoint static range or an unresolved keyword."""
    rule = _rule()
    rule.update(Name="dynamic-block", Action="Block", RemoteDynamicKeywordAddresses=dynamic)
    rule["Address"]["RemoteAddress"] = ["10.77.0.0/16"]
    result = _run(powershell, active_rules=[rule])
    assert not result["attempts"][0]["ok"]
    assert "dynamic" in result["attempts"][0]["error"].lower()
    assert result["events"] == []
    assert result["active_rules"] == [rule]


def test_missing_dynamic_keyword_state_fails_closed(powershell: str) -> None:
    """A missing dynamic-keyword property cannot establish that no keyword is configured."""
    rule = _rule()
    rule.update(Name="unknown-dynamic-block", Action="Block")
    del rule["RemoteDynamicKeywordAddresses"]
    rule["Address"]["RemoteAddress"] = ["10.77.0.0/16"]
    result = _run(powershell, active_rules=[rule])
    assert not result["attempts"][0]["ok"]
    assert "dynamic" in result["attempts"][0]["error"].lower()
    assert result["events"] == []


@pytest.mark.parametrize(("protocol", "port"), [("TCP", "9001"), ("UDP", "9000")])
def test_dynamic_block_with_disjoint_transport_is_ignored(powershell: str, protocol: str, port: str) -> None:
    """A dynamic remote address cannot make a rule for another transport match."""
    rule = _rule()
    rule.update(Name="disjoint-dynamic-block", Action="Block", RemoteDynamicKeywordAddresses=["unresolved"])
    rule["Port"].update(Protocol=protocol, LocalPort=port)
    result = _run(powershell, active_rules=[rule])
    assert result["attempts"][0]["ok"], result["attempts"][0]["error"]
    assert result["active_rules"][0] == rule


def test_dynamic_block_added_during_bootstrap_is_rechecked(powershell: str) -> None:
    """A dynamic block appearing after initial inspection must fail the active-policy recheck."""
    rule = _rule()
    rule.update(Name="late-dynamic-block", Action="Block", RemoteDynamicKeywordAddresses=["unresolved"])
    rule["Address"]["RemoteAddress"] = ["10.77.0.0/16"]
    result = _run(powershell, add_dynamic_block_on_create=rule)
    assert not result["attempts"][0]["ok"]
    assert "dynamic" in result["attempts"][0]["error"].lower()
    assert "add-firewall" in result["events"]
    assert result["events"].count("check-listener") == 1
    assert "remove-firewall" in result["events"]


@pytest.mark.parametrize(
    "failure", ["no_listener", "wrong_owner", "specific_listener", "listener_error", "service_error"]
)
def test_saved_proxy_requires_live_owned_listener(powershell: str, failure: str) -> None:
    """Saved netsh state alone must never be treated as an operational listener."""
    rule = _rule()
    result = _run(
        powershell,
        proxies=["0.0.0.0 9000 10.76.1.5 9000"],
        local_rules=[rule],
        active_rules=[rule],
        **{failure: True},
    )
    assert not result["attempts"][0]["ok"]
    assert not result["attempts"][0]["output"]


def test_new_proxy_without_listener_fails_on_both_attempts(powershell: str) -> None:
    """A failed listener check removes the new proxy and remains failed on retry."""
    result = _run(powershell, attempts=2, no_listener=True)
    assert [attempt["ok"] for attempt in result["attempts"]] == [False, False]
    assert result["events"].count("add-proxy") == 2
    assert result["events"].count("delete-proxy") == 2
    assert "add-firewall" not in result["events"]
    assert result["proxies"] == []
    assert all("listener" in attempt["error"].lower() for attempt in result["attempts"])


@pytest.mark.parametrize("missing", ["Enabled", "Port", "RemoteAddress"])
def test_unknown_active_block_state_fails_closed(powershell: str, missing: str) -> None:
    """Unknown active rule conditions cannot be assumed harmless."""
    rule = _rule()
    rule["Name"] = "unrelated-block"
    rule["Action"] = "Block"
    if missing == "RemoteAddress":
        del rule["Address"]["RemoteAddress"]
    else:
        del rule[missing]
    result = _run(powershell, active_rules=[rule])
    assert not result["attempts"][0]["ok"]
    assert result["attempts"][0]["error"]
    assert result["events"] == []


def test_unhandled_conflict_fails_the_extension_process(powershell: str) -> None:
    """Without a catch block, an inspection conflict produces a nonzero process exit."""
    rule = _rule()
    rule["Description"] = "sensitive-rule-content"
    scenario = {"proxies": [], "local_rules": [rule], "active_rules": [rule]}
    script = MOCKS.split("$results = ", 1)[0] + "\n& $env:GATEWAY_TEST_SCRIPT -DestinationIp '10.76.1.5'\n"
    result = _invoke(powershell, script, scenario)
    assert result.returncode != 0
    assert "conflict" in result.stderr.lower()
    assert "sensitive-rule-content" not in result.stderr


def test_unhandled_missing_listener_fails_the_process(powershell: str) -> None:
    """A runtime verification failure propagates through an uncaught script invocation."""
    rule = _rule()
    scenario = {
        "proxies": ["0.0.0.0 9000 10.76.1.5 9000"],
        "local_rules": [rule],
        "active_rules": [rule],
        "no_listener": True,
    }
    # ConciseView inserts terminal-width line breaks and ANSI markup inside the error message.
    script = (
        MOCKS.split("$results = ", 1)[0]
        + "\n$ErrorView = 'NormalView'\n& $env:GATEWAY_TEST_SCRIPT -DestinationIp '10.76.1.5'\n"
    )
    result = _invoke(powershell, script, scenario)
    assert result.returncode != 0
    assert "no verified wildcard tcp listener" in result.stderr.lower()


def test_template_defers_gateway_configuration() -> None:
    """Network rules must be verified before the helper configures the gateway."""
    template = TEMPLATE.read_text(encoding="utf-8")
    assert "Microsoft.Compute/virtualMachines/runCommands" not in template
    assert "configure_gateway.ps1" not in template


def test_vault_endpoint_waits_for_static_nics() -> None:
    """The dynamic vault endpoint cannot take an address reserved for a VM."""
    compiler = shutil.which("bicep")
    if not compiler:
        candidate = Path.home() / ".azure" / "bin" / ("bicep.exe" if os.name == "nt" else "bicep")
        compiler = str(candidate) if candidate.is_file() else None
    if not compiler:
        pytest.skip("Bicep compiler is not installed")
    result = subprocess.run(
        [compiler, "build", str(TEMPLATE), "--stdout"], capture_output=True, text=True, encoding="utf-8", check=True
    )
    resources = json.loads(result.stdout)["resources"]
    endpoint = next(resource for resource in resources if resource["name"] == "inventory-vault-private-endpoint")
    dependencies = endpoint["dependsOn"]
    for nic in ("inventory-gateway-nic", "inventory-minio-nic"):
        assert any(nic in dependency for dependency in dependencies)


def test_default_allow_with_ignored_rules_is_not_restricted(powershell: str) -> None:
    """A permissive default and ignored rules cannot enforce the intended source restriction."""
    profiles = [
        {
            "Name": name,
            "Enabled": "True",
            "DefaultOutboundAction": "Allow",
            "DefaultInboundAction": "Allow",
            "AllowInboundRules": "False",
        }
        for name in ("Domain", "Private", "Public")
    ]
    result = _run(powershell, profiles=profiles)
    assert not result["attempts"][0]["ok"]
    assert result["events"] == []


def test_unrelated_broad_allow_is_rejected(powershell: str) -> None:
    """An independent allow can bypass the named rule's remote scope."""
    broad = _rule()
    broad["Name"] = "broad-allow"
    broad["Address"]["RemoteAddress"] = ["Any"]
    result = _run(powershell, active_rules=[broad])
    assert not result["attempts"][0]["ok"]
    assert result["events"] == []
    assert result["active_rules"] == [broad]


def test_current_review_can_allow_existing_inbound_rules(powershell: str) -> None:
    """The explicit lab exception leaves existing rules untouched and creates the scoped listener rule."""
    broad = _rule()
    broad["Name"] = "broad-allow"
    broad["Address"]["RemoteAddress"] = ["Any"]
    result = _run(powershell, active_rules=[broad], allow_existing_inbound=True)
    assert result["attempts"][0]["ok"]
    assert broad in result["active_rules"]
    assert any(rule["Name"] == "inventory-private-s3-forwarder" for rule in result["active_rules"])


def test_failed_final_mapping_removes_new_firewall_rule(powershell: str) -> None:
    """Do not leave a new allow behind when the mapping already changed."""
    result = _run(powershell, proxy_on_add="0.0.0.0 9000 10.76.1.7 9000")
    assert not result["attempts"][0]["ok"]
    assert result["local_rules"] == []
    assert result["active_rules"] == []
    assert result["proxies"] == ["0.0.0.0 9000 10.76.1.7 9000"]


def test_listener_disappearing_during_final_mapping_check_fails(powershell: str) -> None:
    """Recheck the listener after the final mapping inspection."""
    result = _run(
        powershell,
        proxies=["0.0.0.0 9000 10.76.1.5 9000"],
        local_rules=[_rule()],
        active_rules=[_rule()],
        lose_listener_on_show=3,
    )
    assert not result["attempts"][0]["ok"]
    assert "listener" in result["attempts"][0]["error"].lower()


def test_mapping_changed_after_firewall_creation_rolls_back_only_created_rule(powershell: str) -> None:
    """A late mapping change removes our allow without overwriting the changed mapping."""
    unrelated = _rule()
    unrelated["Name"] = "unrelated"
    unrelated["Port"]["LocalPort"] = "8080"
    other_proxy = "127.0.0.1 8080 10.76.1.6 8080"
    changed = "0.0.0.0 9000 10.76.1.7 9000"
    result = _run(
        powershell,
        proxies=[other_proxy],
        local_rules=[unrelated],
        active_rules=[unrelated],
        change_proxy_on_show={"count": 3, "value": changed},
    )
    assert not result["attempts"][0]["ok"]
    assert "conflict" in result["attempts"][0]["error"].lower()
    assert result["local_rules"] == [unrelated]
    assert result["active_rules"] == [unrelated]
    assert result["proxies"] == [other_proxy, changed]
    assert "remove-firewall" in result["events"]
    assert "delete-proxy" not in result["events"]


def test_final_policy_failure_preserves_existing_rule_and_proxy(powershell: str) -> None:
    """A failure never rolls back the previously existing configuration."""
    rule = _rule()
    result = _run(
        powershell,
        proxies=["0.0.0.0 9000 10.76.1.5 9000"],
        local_rules=[rule],
        active_rules=[rule],
        listener_error=True,
    )
    assert not result["attempts"][0]["ok"]
    assert result["local_rules"] == [rule]
    assert result["active_rules"] == [rule]
    assert result["proxies"] == ["0.0.0.0 9000 10.76.1.5 9000"]
    assert "remove-firewall" not in result["events"]
    assert "delete-proxy" not in result["events"]


@pytest.mark.parametrize(
    ("remote", "permitted"),
    [
        ("10.76.2.128/25", True),
        ("168.63.129.16/32", True),
        ("10.76.2.0/23", False),
        ("10.76.3.1", False),
        ("LocalSubnet", False),
    ],
)
def test_other_allow_remote_scope_is_conservative(powershell: str, remote: str, permitted: bool) -> None:
    """Only independent allows wholly inside the permitted remote ranges are safe."""
    rule = _rule()
    rule["Name"] = "other-allow"
    rule["Address"]["RemoteAddress"] = [remote]
    result = _run(powershell, active_rules=[rule])
    assert result["attempts"][0]["ok"] == permitted, result["attempts"][0]["error"]
    assert result["active_rules"][0] == rule


@pytest.mark.parametrize("failure", ["remove_rule_error", "change_created_rule"])
def test_rollback_problem_is_reported_without_touching_changed_state(powershell: str, failure: str) -> None:
    """Rollback failures and concurrent firewall changes are visible, never silently overwritten."""
    broad = _rule()
    broad["Name"] = "late-broad-allow"
    broad["Address"]["RemoteAddress"] = ["Any"]
    result = _run(powershell, add_allow_on_create=broad, **{failure: True})
    assert not result["attempts"][0]["ok"]
    assert "rollback" in result["attempts"][0]["error"].lower()
    assert len(result["local_rules"]) == 1
    assert broad in result["active_rules"]
    assert result["proxies"] == []
    if failure == "change_created_rule":
        assert "remove-firewall" not in result["events"]


def test_failed_readiness_removes_only_new_state(powershell: str) -> None:
    """Rollback preserves unrelated proxy and firewall policy."""
    unrelated = _rule()
    unrelated["Name"] = "unrelated"
    unrelated["Port"]["LocalPort"] = "8080"
    other_proxy = "127.0.0.1 8080 10.76.1.6 8080"
    broad = _rule()
    broad["Name"] = "late-broad-allow"
    broad["Address"]["RemoteAddress"] = ["Any"]
    result = _run(
        powershell,
        proxies=[other_proxy],
        local_rules=[unrelated],
        active_rules=[unrelated],
        add_allow_on_create=broad,
    )
    assert not result["attempts"][0]["ok"]
    assert result["proxies"] == [other_proxy]
    assert result["local_rules"] == [unrelated]
    assert result["active_rules"] == [unrelated, broad]
    assert "remove-firewall" in result["events"]
    assert "delete-proxy" in result["events"]


@pytest.mark.parametrize("failure", ["new_rule_error_after_write", "add_error_after_write"])
def test_failed_create_after_write_is_rolled_back(powershell: str, failure: str) -> None:
    """Unsuccessful create responses can still have committed state."""
    result = _run(powershell, **{failure: True})
    assert not result["attempts"][0]["ok"]
    assert result["proxies"] == []
    assert result["local_rules"] == []
    assert result["active_rules"] == []
    assert "delete-proxy" in result["events"]
    if failure == "new_rule_error_after_write":
        assert "remove-firewall" in result["events"]


@pytest.mark.parametrize(
    ("failure", "message"),
    [
        ("remove_active_without_effect", "firewall rule"),
        ("remove_local_without_effect", "firewall rule"),
        ("delete_without_effect", "forwarding rule"),
    ],
)
def test_ineffective_successful_removal_is_reported(powershell: str, failure: str, message: str) -> None:
    """A successful API response is not proof that access was removed."""
    broad = _rule()
    broad.update(Name="late-broad-allow")
    broad["Address"]["RemoteAddress"] = ["Any"]
    result = _run(powershell, add_allow_on_create=broad, **{failure: True})
    assert not result["attempts"][0]["ok"]
    assert "rollback" in result["attempts"][0]["error"].lower()
    assert message in result["attempts"][0]["error"].lower()
    if failure.startswith("remove_"):
        store = result["active_rules"] if failure == "remove_active_without_effect" else result["local_rules"]
        assert any(rule["Name"] == "inventory-private-s3-forwarder" for rule in store)
    else:
        assert result["proxies"] == ["0.0.0.0 9000 10.76.1.5 9000"]


@pytest.mark.parametrize("creation_failed", [False, True])
def test_same_name_replacement_is_not_removed(powershell: str, creation_failed: bool) -> None:
    """A replacement with the same Windows InstanceID but no per-run marker is not ours."""
    broad = _rule()
    broad.update(Name="late-broad-allow")
    broad["Address"]["RemoteAddress"] = ["Any"]
    result = _run(
        powershell, add_allow_on_create=broad, replace_same_name=True, new_rule_error_after_write=creation_failed
    )
    assert not result["attempts"][0]["ok"]
    assert "rollback" in result["attempts"][0]["error"].lower()
    assert "remove-firewall" not in result["events"]
    assert result["local_rules"][0]["OtherActorReplacement"]
    assert result["proxies"] == []


@pytest.mark.parametrize(
    "failure", ["listener_error", "start_service_error_after_write", "set_service_error_after_write"]
)
def test_failed_readiness_restores_stopped_service(powershell: str, failure: str) -> None:
    """Restore both service state and startup mode, including failures after mutation."""
    result = _run(powershell, initial_service_state="Stopped", **{failure: True})
    assert not result["attempts"][0]["ok"]
    assert result["service_state"] == "Stopped"
    assert result["service_mode"] == "Manual"
    assert result["proxies"] == []


def test_stopped_service_with_saved_mappings_is_not_started(powershell: str) -> None:
    """Starting IP Helper would activate unrelated saved mappings."""
    proxy = "0.0.0.0 8080 10.76.1.6 8080"
    result = _run(powershell, initial_service_state="Stopped", proxies=[proxy])
    assert not result["attempts"][0]["ok"]
    assert "saved forwarding mappings" in result["attempts"][0]["error"].lower()
    assert result["events"] == []
    assert result["service_state"] == "Stopped"
    assert result["service_mode"] == "Manual"
    assert result["proxies"] == [proxy]


def test_failed_service_stop_is_reported(powershell: str) -> None:
    """A no-op stop response cannot conceal a running service."""
    result = _run(powershell, initial_service_state="Stopped", listener_error=True, stop_without_effect=True)
    assert not result["attempts"][0]["ok"]
    assert "rollback" in result["attempts"][0]["error"].lower()
    assert "ip helper state" in result["attempts"][0]["error"].lower()
    assert result["service_state"] == "Running"


def test_failed_service_mode_restoration_is_reported(powershell: str) -> None:
    """A no-op startup-mode restore cannot conceal automatic startup."""
    result = _run(powershell, listener_error=True, restore_mode_without_effect=True)
    assert not result["attempts"][0]["ok"]
    assert "ip helper startup mode" in result["attempts"][0]["error"].lower()
    assert result["service_mode"] == "Auto"


def test_mapping_arriving_before_service_start_is_not_activated(powershell: str) -> None:
    """Recheck saved mappings immediately before starting an initially stopped service."""
    proxy = "0.0.0.0 8080 10.76.1.6 8080"
    result = _run(powershell, initial_service_state="Stopped", proxy_on_set=proxy)
    assert not result["attempts"][0]["ok"]
    assert "saved forwarding mappings" in result["attempts"][0]["error"].lower()
    assert "start-service" not in result["events"]
    assert result["service_state"] == "Stopped"
    assert result["service_mode"] == "Manual"
    assert result["proxies"] == [proxy]


def test_new_unrelated_mapping_prevents_service_stop(powershell: str) -> None:
    """Do not stop the service when another actor added a mapping during startup."""
    proxy = "0.0.0.0 8080 10.76.1.6 8080"
    result = _run(powershell, initial_service_state="Stopped", proxies_on_start=[proxy], listener_error=True)
    assert not result["attempts"][0]["ok"]
    assert "ip helper state" in result["attempts"][0]["error"].lower()
    assert "stop-service" not in result["events"]
    assert result["proxies"] == [proxy]
    assert result["service_state"] == "Running"
    assert result["service_mode"] == "Manual"


def test_dynamic_inbound_allow_is_rejected(powershell: str) -> None:
    """A narrow static address cannot bound a dynamic remote-address keyword."""
    rule = _rule()
    rule["Name"] = "dynamic-allow"
    rule["RemoteDynamicKeywordAddresses"] = ["{00000000-0000-0000-0000-000000000001}"]
    result = _run(powershell, active_rules=[rule])
    assert not result["attempts"][0]["ok"]
    assert "dynamic" in result["attempts"][0]["error"].lower()
    assert result["events"] == []


def test_success_does_not_claim_process_listener_is_service_owned(powershell: str) -> None:
    """A shared host PID cannot prove which service owns the listener."""
    result = _run(powershell)
    assert result["attempts"][0]["ok"]
    output = result["attempts"][0]["output"].lower()
    assert "host process" in output
    assert "does not prove service ownership" in output
    assert "end-to-end connectivity is not verified" in output


def test_vault_does_not_request_recovery() -> None:
    """The lab vault explicitly uses normal creation rather than recovery."""
    template = TEMPLATE.read_text(encoding="utf-8")
    vault = template.split("resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' = {", 1)[1]
    vault = vault.split("\nresource ", 1)[0]
    assert "createMode: 'default'" in vault
