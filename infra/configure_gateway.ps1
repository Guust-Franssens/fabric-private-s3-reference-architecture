param(
    [Parameter(Mandatory = $true)]
    [string] $DestinationIp,
    [ValidateSet('strict', 'allow-existing')]
    [string] $InboundReview = 'strict',
    [ValidateSet(9000, 8181)]
    [int] $ListenPort = 9000
)

$ErrorActionPreference = 'Stop'
$ruleName = if ($ListenPort -eq 9000) { 'inventory-private-s3-forwarder' } else { 'inventory-private-polaris-forwarder' }
$ruleDisplayName = if ($ListenPort -eq 9000) { 'Inventory private S3 forwarding' } else { 'Inventory private Polaris forwarding' }

function Test-SingleValue($Value, [string[]] $Expected) {
    $values = @($Value)
    return $values.Count -eq 1 -and $Expected -contains [string] $values[0]
}

function Test-Unrestricted($Value) {
    return $null -eq $Value -or @($Value).Count -eq 0 -or (Test-SingleValue $Value @('', 'Any'))
}

function Assert-Fields($Object, [hashtable] $Fields) {
    foreach ($name in $Fields.Keys) {
        $property = $Object.PSObject.Properties[$name]
        if ($null -eq $property) {
            throw "Cannot verify firewall rule: missing $name."
        }
        $expected = $Fields[$name]
        $fieldMatches = if ($expected -is [string] -and $expected -eq '*') {
            Test-Unrestricted $property.Value
        } else {
            Test-SingleValue $property.Value $expected
        }
        if (-not $fieldMatches) {
            throw "Existing firewall rule conflicts in $name."
        }
    }
}

function Get-RuleFilter($Command, $Rule) {
    $filters = @(& $Command -AssociatedNetFirewallRule $Rule)
    if ($filters.Count -ne 1) {
        throw "Cannot verify firewall rule: $Command returned $($filters.Count) filters."
    }
    return $filters[0]
}

function Assert-ExpectedFirewallRule($Rule) {
    Assert-Fields $Rule @{
        DisplayName = $ruleDisplayName; Group = '*'
        Enabled = 'True'; Profile = 'Any'; Platform = '*'; Direction = 'Inbound'; Action = 'Allow'
        EdgeTraversalPolicy = 'Block'; LooseSourceMapping = 'False'; LocalOnlyMapping = 'False'; Owner = '*'
    }
    if ($null -eq $Rule.PSObject.Properties['Description'] -or
        (-not (Test-Unrestricted $Rule.Description) -and
         [string] $Rule.Description -notmatch '^gateway-bootstrap:[0-9a-f]{32}$')) {
        throw 'Existing firewall rule conflicts in Description.'
    }
    foreach ($name in 'RemoteDynamicKeywordAddresses', 'PolicyAppId') {
        if ($null -ne $Rule.PSObject.Properties[$name] -and -not (Test-Unrestricted $Rule.$name)) {
            throw "Existing firewall rule conflicts in $name."
        }
    }
    $port = Get-RuleFilter 'Get-NetFirewallPortFilter' $Rule
    $address = Get-RuleFilter 'Get-NetFirewallAddressFilter' $Rule
    $app = Get-RuleFilter 'Get-NetFirewallApplicationFilter' $Rule
    $service = Get-RuleFilter 'Get-NetFirewallServiceFilter' $Rule
    $interface = Get-RuleFilter 'Get-NetFirewallInterfaceFilter' $Rule
    $interfaceType = Get-RuleFilter 'Get-NetFirewallInterfaceTypeFilter' $Rule
    $security = Get-RuleFilter 'Get-NetFirewallSecurityFilter' $Rule

    Assert-Fields $port @{
        Protocol = @('TCP', '6'); LocalPort = [string] $ListenPort; RemotePort = '*'; IcmpType = '*'; DynamicTarget = '*'
    }
    Assert-Fields $address @{ LocalAddress = '*' }
    Assert-Fields $app @{ Program = '*'; Package = '*' }
    Assert-Fields $service @{ Service = '*' }
    Assert-Fields $interface @{ InterfaceAlias = '*' }
    Assert-Fields $interfaceType @{ InterfaceType = 'Any' }
    Assert-Fields $security @{
        Authentication = 'NotRequired'; Encryption = 'NotRequired'; OverrideBlockRules = 'False'
        LocalUser = '*'; RemoteUser = '*'; RemoteMachine = '*'
    }
    if ($null -eq $address.PSObject.Properties['RemoteAddress']) {
        throw 'Cannot verify firewall rule: missing RemoteAddress.'
    }

    $remoteAddresses = @($address.RemoteAddress | ForEach-Object {
        switch -Regex ([string] $_) {
            '^10\.76\.2\.0/(24|255\.255\.255\.0)$|^10\.76\.2\.0-10\.76\.2\.255$' { '10.76.2.0/24'; break }
            '^168\.63\.129\.16(/(32|255\.255\.255\.255))?$' { '168.63.129.16'; break }
            default { [string] $_ }
        }
    })
    $expectedAddresses = @('10.76.2.0/24', '168.63.129.16')
    if ($remoteAddresses.Count -ne 2 -or @(Compare-Object $expectedAddresses $remoteAddresses).Count -ne 0) {
        throw 'Existing firewall rule conflicts in RemoteAddress.'
    }
}

function Get-IPv4Number([string] $Text) {
    $ip = $null
    if (-not [System.Net.IPAddress]::TryParse($Text, [ref] $ip) -or
        $ip.AddressFamily -ne [System.Net.Sockets.AddressFamily]::InterNetwork) {
        return $null
    }
    $bytes = $ip.GetAddressBytes()
    return ([long] $bytes[0] * 16777216 + [long] $bytes[1] * 65536 + [long] $bytes[2] * 256 + $bytes[3])
}

function Get-AddressRange([string] $text) {
        $start = $null
        $end = $null
        if ($text -match '^(.+)-(.+)$') {
            $start = Get-IPv4Number $Matches[1]
            $end = Get-IPv4Number $Matches[2]
        } elseif ($text -match '^(.+)/(.+)$') {
            $ip = Get-IPv4Number $Matches[1]
            $prefix = 0
            if ([int]::TryParse($Matches[2], [ref] $prefix) -and $prefix -ge 0 -and $prefix -le 32) {
                $mask = [long] (4294967295 - ([math]::Pow(2, 32 - $prefix) - 1))
            } else {
                $mask = Get-IPv4Number $Matches[2]
                if ($null -ne $mask) {
                    $inverse = 4294967295 - $mask
                    if (($inverse -band ($inverse + 1)) -ne 0) { $mask = $null }
                }
            }
            if ($null -ne $ip -and $null -ne $mask) {
                $start = $ip -band $mask
                $end = $start + 4294967295 - $mask
            }
        } else {
            $start = Get-IPv4Number $text
            $end = $start
        }
        if ($null -eq $start -or $null -eq $end -or $start -gt $end) { return $null }
        return @{ Start = $start; End = $end }
}

function Test-RemoteOverlap($Addresses, [string] $Direction) {
    foreach ($address in @($Addresses)) {
        $range = Get-AddressRange ([string] $address)
        if ($null -eq $range) { return $true }
        $start = $range.Start
        $end = $range.End
        if ($Direction -eq 'Outbound') {
            $destination = Get-IPv4Number $DestinationIp
            if ($start -le $destination -and $end -ge $destination) { return $true }
        } else {
            $subnetStart = Get-IPv4Number '10.76.2.0'
            $subnetEnd = Get-IPv4Number '10.76.2.255'
            $probe = Get-IPv4Number '168.63.129.16'
            if (($start -le $subnetEnd -and $end -ge $subnetStart) -or
                ($start -le $probe -and $end -ge $probe)) { return $true }
        }
    }
    return @($Addresses).Count -eq 0
}

function Assert-RestrictedInboundAllows($Rules) {
    $subnetStart = Get-IPv4Number '10.76.2.0'
    $subnetEnd = Get-IPv4Number '10.76.2.255'
    $probe = Get-IPv4Number '168.63.129.16'
    foreach ($rule in $Rules) {
        if ([string] $rule.Enabled -ne 'True' -or [string] $rule.Direction -ne 'Inbound' -or
            [string] $rule.Action -ne 'Allow') { continue }
        $port = Get-RuleFilter 'Get-NetFirewallPortFilter' $rule
        if ($null -eq $port.PSObject.Properties['Protocol'] -or $null -eq $port.Protocol -or
            $null -eq $port.PSObject.Properties['LocalPort'] -or $null -eq $port.LocalPort) {
            throw 'Cannot verify active inbound allow rule transport.'
        }
        if ([string] $port.Protocol -in @('UDP', '17', 'ICMPv4', '1', 'ICMPv6', '58')) { continue }
        if (-not (Test-PortOverlap $port.LocalPort)) { continue }
        $dynamic = $rule.PSObject.Properties['RemoteDynamicKeywordAddresses']
        if ($null -eq $dynamic -or $dynamic.Value -isnot [array] -or $dynamic.Value.Count -ne 0) {
            throw 'Cannot exclude an active inbound allow rule with dynamic or unknown remote addresses.'
        }
        $address = Get-RuleFilter 'Get-NetFirewallAddressFilter' $rule
        if ($null -eq $address.PSObject.Properties['RemoteAddress'] -or
            $null -eq $address.RemoteAddress -or @($address.RemoteAddress).Count -eq 0) {
            throw 'Cannot verify active inbound allow rule remote addresses.'
        }
        foreach ($entry in @($address.RemoteAddress)) {
            $range = Get-AddressRange ([string] $entry)
            if ($null -eq $range -or -not (
                ($range.Start -ge $subnetStart -and $range.End -le $subnetEnd) -or
                ($range.Start -eq $probe -and $range.End -eq $probe))) {
                throw 'Active inbound allow rule may permit traffic outside the intended remote addresses.'
            }
        }
    }
}

function Test-PortOverlap($Ports) {
    foreach ($port in @($Ports)) {
        if ([string] $port -match '^(\d+)(?:-(\d+))?$') {
            $start = [long] $Matches[1]
            $end = if ($Matches[2]) { [long] $Matches[2] } else { $start }
            if ($start -gt $end -or $end -gt 65535) { return $true }
            if ($start -le $ListenPort -and $end -ge $ListenPort) { return $true }
        } else {
            return $true
        }
    }
    return @($Ports).Count -eq 0
}

function Assert-NoOverlappingBlockRules($Rules) {
    foreach ($rule in $Rules) {
        foreach ($name in 'Enabled', 'Direction', 'Action') {
            if ($null -eq $rule.PSObject.Properties[$name]) {
                throw "Cannot verify active firewall policy: missing $name."
            }
        }
        if ([string] $rule.Enabled -eq 'False') { continue }
        if ([string] $rule.Enabled -ne 'True') { throw 'Cannot verify active firewall rule enabled state.' }
        $direction = [string] $rule.Direction
        if ($direction -notin @('Inbound', 'Outbound')) { throw 'Cannot verify active firewall rule direction.' }
        if ([string] $rule.Action -eq 'Allow') { continue }
        if ([string] $rule.Action -ne 'Block') { throw 'Cannot verify active firewall rule action.' }
        $port = Get-RuleFilter 'Get-NetFirewallPortFilter' $rule
        $portName = if ($direction -eq 'Inbound') { 'LocalPort' } else { 'RemotePort' }
        foreach ($name in 'Protocol', $portName) {
            if ($null -eq $port.PSObject.Properties[$name] -or $null -eq $port.$name) {
                throw "Cannot verify active block rule: missing $name."
            }
        }
        if ([string] $port.Protocol -in @('UDP', '17', 'ICMPv4', '1', 'ICMPv6', '58')) { continue }
        if (-not (Test-PortOverlap $port.$portName)) { continue }
        # Dynamic addresses can change independently of the currently displayed static ranges.
        $dynamic = $rule.PSObject.Properties['RemoteDynamicKeywordAddresses']
        if ($null -eq $dynamic -or $dynamic.Value -isnot [array] -or $dynamic.Value.Count -ne 0) {
            throw 'Cannot exclude an active block rule with dynamic or unknown remote addresses.'
        }
        $address = Get-RuleFilter 'Get-NetFirewallAddressFilter' $rule
        if ($null -eq $address.PSObject.Properties['RemoteAddress'] -or $null -eq $address.RemoteAddress) {
            throw 'Cannot verify active block rule: missing RemoteAddress.'
        }
        # Application/service restrictions are not excluded: the service executable and
        # firewall path aliases may not be observable with sufficient certainty.
        if (Test-RemoteOverlap $address.RemoteAddress $direction) {
            throw "Active $direction block rule may overlap forwarding traffic, including application-scoped rules; inspect firewall policy."
        }
    }
}

function Assert-OutboundProfiles {
    $profiles = @(Get-NetFirewallProfile -PolicyStore ActiveStore)
    foreach ($name in 'Domain', 'Private', 'Public') {
        $profile = @($profiles | Where-Object { $_.Name -eq $name })
        if ($profile.Count -ne 1 -or [string] $profile[0].Enabled -ne 'True' -or
            [string] $profile[0].DefaultOutboundAction -ne 'Allow') {
            throw "Cannot verify active $name firewall profile: firewall must be enabled and default outbound action Allow."
        }
        if ([string] $profile[0].AllowInboundRules -ne 'True' -or
            [string] $profile[0].DefaultInboundAction -ne 'Block') {
            throw "Cannot verify active $name firewall profile: inbound rules must apply and default inbound action must be Block."
        }
    }
}

function Assert-ForwarderListener {
    $service = Get-CimInstance -ClassName Win32_Service -Filter "Name='iphlpsvc'"
    if (@($service).Count -ne 1 -or $service.State -ne 'Running' -or
        $null -eq $service.ProcessId -or [long] $service.ProcessId -le 0) {
        throw 'Cannot verify the running IP Helper service.'
    }
    if ($service.StartMode -ne 'Auto') {
        throw 'Cannot verify IP Helper automatic startup mode.'
    }
    for ($i = 0; $i -lt 5; $i++) {
        $listeners = @(Get-NetTCPConnection -State Listen)
        $matching = @($listeners | Where-Object {
            $_.LocalAddress -eq '0.0.0.0' -and $_.LocalPort -eq $ListenPort -and
            $_.State -eq 'Listen' -and $_.OwningProcess -eq $service.ProcessId
        })
        if ($matching.Count -eq 1) { return }
        if ($i -lt 4) { Start-Sleep -Seconds 2 }
    }
    throw "The IP Helper host process has no verified wildcard TCP listener on port $ListenPort."
}

function Get-ForwardingRules {
    $existing = & netsh interface portproxy show all
    if ($LASTEXITCODE -ne 0) {
        throw 'Unable to inspect existing TCP forwarding rules.'
    }
    return @($existing)
}

function Test-ForwardingRule {
    $existing = @(Get-ForwardingRules)
    $forwarder = @($existing | Where-Object { $_ -match "^\s*\S+\s+$ListenPort\s+\S+\s+\S+\s*$" })
    if ($forwarder.Count -gt 1) {
        throw "Multiple forwarding rules already listen on port $ListenPort."
    }
    if ($forwarder.Count -eq 1) {
        $expected = "^\s*0\.0\.0\.0\s+$ListenPort\s+" + [regex]::Escape($DestinationIp) + "\s+$ListenPort\s*$"
        if ($forwarder[0] -notmatch $expected) {
            throw "Existing forwarding rule on port $ListenPort conflicts."
        }
    }
    return $forwarder.Count -eq 1
}

if ($null -eq (Get-IPv4Number $DestinationIp)) {
    throw 'DestinationIp must be a valid IPv4 address.'
}
$forwarderExists = Test-ForwardingRule

$rules = @(Get-NetFirewallRule -PolicyStore PersistentStore | Where-Object Name -eq $ruleName)
$allActiveRules = @(Get-NetFirewallRule -PolicyStore ActiveStore)
$activeRules = @($allActiveRules | Where-Object Name -eq $ruleName)
if ($rules.Count -gt 1 -or $activeRules.Count -gt 1) {
    throw 'Multiple forwarder firewall rules exist.'
}
if ($rules.Count -ne $activeRules.Count) {
    throw 'Forwarder firewall rule differs between local and active policy.'
}
if ($rules.Count -eq 1) {
    Assert-ExpectedFirewallRule $rules[0]
    Assert-ExpectedFirewallRule $activeRules[0]
}
Assert-NoOverlappingBlockRules $allActiveRules
if ($InboundReview -eq 'strict') { Assert-RestrictedInboundAllows $allActiveRules }
Assert-OutboundProfiles

$initialService = Get-CimInstance -ClassName Win32_Service -Filter "Name='iphlpsvc'"
if (@($initialService).Count -ne 1 -or $initialService.State -notin @('Running', 'Stopped') -or
    $initialService.StartMode -notin @('Auto', 'Manual', 'Disabled')) {
    throw 'Cannot verify initial IP Helper state and startup mode.'
}
if ($initialService.State -eq 'Stopped' -and @(Get-ForwardingRules | Where-Object {
    $_ -match '^\s*\S+\s+\d+\s+\S+\s+\d+\s*$'
}).Count -gt 0) {
    throw 'Cannot start stopped IP Helper while saved forwarding mappings exist; inspect them first.'
}
$originalState = [string] $initialService.State
$originalMode = [string] $initialService.StartMode
$serviceModeAttempted = $false
$serviceStartAttempted = $false
$ruleAttempted = $false
$proxyAttempted = $false
$ruleMarker = 'gateway-bootstrap:' + [guid]::NewGuid().ToString('N')
try {
    $serviceModeAttempted = $true
    Set-Service -Name iphlpsvc -StartupType Automatic
    if ($originalState -eq 'Stopped' -and @(Get-ForwardingRules | Where-Object {
        $_ -match '^\s*\S+\s+\d+\s+\S+\s+\d+\s*$'
    }).Count -gt 0) {
        throw 'Cannot start stopped IP Helper while saved forwarding mappings exist; inspect them first.'
    }
    $serviceStartAttempted = $true
    Start-Service -Name iphlpsvc

    $currentPolicy = @(Get-NetFirewallRule -PolicyStore ActiveStore)
    Assert-NoOverlappingBlockRules $currentPolicy
    if ($InboundReview -eq 'strict') { Assert-RestrictedInboundAllows $currentPolicy }
    Assert-OutboundProfiles

    if (-not $forwarderExists) {
        $proxyAttempted = $true
        & netsh interface portproxy add v4tov4 listenaddress=0.0.0.0 "listenport=$ListenPort" "connectaddress=$DestinationIp" "connectport=$ListenPort"
        if ($LASTEXITCODE -ne 0) {
            throw 'Unable to configure the TCP forwarding rule.'
        }
    }

    Assert-ForwarderListener
    if (-not (Test-ForwardingRule)) { throw 'The expected TCP forwarding rule is missing.' }
    if ($rules.Count -eq 0) {
        $ruleAttempted = $true
        $null = New-NetFirewallRule -Name $ruleName -DisplayName $ruleDisplayName -Description $ruleMarker `
            -Direction Inbound -Action Allow -Protocol TCP -LocalPort $ListenPort `
            -RemoteAddress '10.76.2.0/24', '168.63.129.16'
    }
    $allActiveRules = @(Get-NetFirewallRule -PolicyStore ActiveStore)
    $activeRules = @($allActiveRules | Where-Object Name -eq $ruleName)
    $rules = @(Get-NetFirewallRule -PolicyStore PersistentStore | Where-Object Name -eq $ruleName)
    if ($rules.Count -ne 1 -or $activeRules.Count -ne 1) { throw 'Forwarder firewall rule is not active and persistent.' }
    Assert-ExpectedFirewallRule $rules[0]
    Assert-ExpectedFirewallRule $activeRules[0]
    Assert-NoOverlappingBlockRules $allActiveRules
    if ($InboundReview -eq 'strict') { Assert-RestrictedInboundAllows $allActiveRules }
    Assert-OutboundProfiles
    if (-not (Test-ForwardingRule)) { throw 'The expected TCP forwarding rule is missing.' }
    Assert-ForwarderListener
} catch {
    $failure = $_
    $rollbackErrors = @()
    if ($ruleAttempted) {
        try {
            $current = @(Get-NetFirewallRule -PolicyStore PersistentStore | Where-Object Name -eq $ruleName)
            $effective = @(Get-NetFirewallRule -PolicyStore ActiveStore | Where-Object Name -eq $ruleName)
            if ($current.Count -eq 0 -and $effective.Count -eq 0) {
                # Nothing remains to remove.
            } elseif ($current.Count -ne 1 -or $current[0].Description -ne $ruleMarker) {
                throw 'Created firewall rule cannot be identified.'
            } else {
                Assert-ExpectedFirewallRule $current[0]
                Remove-NetFirewallRule -InputObject $current[0]
                $remainingLocal = @(Get-NetFirewallRule -PolicyStore PersistentStore | Where-Object Name -eq $ruleName)
                $remainingActive = @(Get-NetFirewallRule -PolicyStore ActiveStore | Where-Object Name -eq $ruleName)
                if ($remainingLocal.Count -ne 0 -or $remainingActive.Count -ne 0) {
                    throw 'Firewall rule removal could not be verified.'
                }
            }
        } catch { $rollbackErrors += 'firewall rule (changed or unavailable)' }
    }
    if ($proxyAttempted) {
        try {
            if (Test-ForwardingRule) {
                & netsh interface portproxy delete v4tov4 listenaddress=0.0.0.0 "listenport=$ListenPort"
                if ($LASTEXITCODE -ne 0) { throw 'Unable to remove forwarding rule.' }
                if (Test-ForwardingRule) { throw 'Forwarding rule removal could not be verified.' }
            }
        } catch { $rollbackErrors += 'forwarding rule (changed or unavailable)' }
    }
    if ($serviceStartAttempted -and $originalState -eq 'Stopped') {
        try {
            $service = Get-CimInstance -ClassName Win32_Service -Filter "Name='iphlpsvc'"
            if ($service.State -eq 'Running') {
                if (@(Get-ForwardingRules | Where-Object {
                    $_ -match '^\s*\S+\s+\d+\s+\S+\s+\d+\s*$'
                }).Count -ne 0) { throw 'Saved forwarding mappings appeared.' }
                Stop-Service -Name iphlpsvc
                $service = Get-CimInstance -ClassName Win32_Service -Filter "Name='iphlpsvc'"
            }
            if ($service.State -ne 'Stopped') { throw 'Service stop could not be verified.' }
        } catch { $rollbackErrors += 'IP Helper state (changed or unavailable)' }
    }
    if ($serviceModeAttempted -and $originalMode -ne 'Auto') {
        try {
            $service = Get-CimInstance -ClassName Win32_Service -Filter "Name='iphlpsvc'"
            if ($service.StartMode -eq 'Auto') {
                $startup = if ($originalMode -eq 'Manual') { 'Manual' } else { 'Disabled' }
                Set-Service -Name iphlpsvc -StartupType $startup
                $service = Get-CimInstance -ClassName Win32_Service -Filter "Name='iphlpsvc'"
            }
            if ($service.StartMode -ne $originalMode) { throw 'Service startup restoration could not be verified.' }
        } catch { $rollbackErrors += 'IP Helper startup mode (changed or unavailable)' }
    }
    if ($rollbackErrors.Count -gt 0) {
        throw "Readiness failed: $($failure.Exception.Message) Rollback could not verify or remove: $($rollbackErrors -join ', '). Rollback checks are not atomic; concurrent replacement cannot be excluded."
    }
    throw "Readiness failed: $($failure.Exception.Message) Rollback checks are not atomic; concurrent replacement cannot be excluded."
}
Write-Output "Forwarder policy, mapping, and a listener in the IP Helper host process were checked sequentially, not atomically; process ownership does not prove service ownership and they can change during or after checks. End-to-end connectivity is not verified. Please install and register the standard gateway manually."
