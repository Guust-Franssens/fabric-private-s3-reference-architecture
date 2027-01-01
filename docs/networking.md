# Networking: what the lab chose, and what production needs

This page explains the network behind the private S3 path: what it does, which limits the lab accepts on purpose, what
breaks or needs redesign at enterprise scale, and how to build the enterprise-grade version. It is written for readers
who know Fabric and data platforms better than Azure networking; the [terms](#terms) are at the end.

**The lab is a demonstration, not a production network.** It shows that Fabric can write to S3-compatible storage and a
catalog that sit on a private network, with the hostnames kept private end to end. It keeps everything cheap,
disposable and easy to audit, so every hop has exactly one instance. Microsoft's own guidance
([managed private endpoints to on-premises sources](https://learn.microsoft.com/en-us/fabric/security/connect-to-on-premise-sources-using-managed-private-endpoints))
uses the same pattern and says production needs more.

Evidence labels used below: **Documented** means a Microsoft Learn page says so (checked 1 January 2027; pages change,
so recheck before relying on a number). **Lab design** means it follows from the files in `infra/`. **Measured** means
it was run in this lab on 1 January 2027 (the [measurements](#measured-in-this-lab) are listed below). **Not tested
here** means none of those was exercised in this lab.

## How the path works

```mermaid
flowchart LR
  subgraph Fabric["Fabric (Microsoft-managed)"]
    NB["Spark or Python notebook"]
    MPE["Managed private endpoint"]
    SC["OneLake shortcut reads"]
  end
  subgraph Lab["Lab VNet 10.76.0.0/16"]
    PLS["Private Link Service<br/>1 NAT IP"]
    LB["Standard internal load balancer<br/>1 backend"]
    GW["Windows VM: gateway + port proxy"]
    ST["Storage VM: S3 9000, Polaris 8181"]
    NAT["NAT gateway: 1 public IP, open egress"]
  end
  NB --> MPE --> PLS --> LB --> GW --> ST
  SC -->|"on-premises data gateway"| GW
  GW --- NAT
  ST --- NAT
  NAT --> Internet["Entra, Docker, apt, Azure Relay"]
```

- **Write path.** The notebook connects to the S3 or Polaris hostname. Fabric resolves that name through its managed
  private endpoint (MPE). The MPE is Fabric's request for a private connection to your Private Link Service (PLS), the
  published "front door" of your network. You approve the request once. Traffic then reaches a Standard internal load
  balancer, a TCP forwarder (the Windows port proxy on the gateway VM) and the storage VM. TLS passes through
  unchanged, so the certificate on the storage VM must match the hostname the notebook used.
- **Read path.** OneLake shortcuts read S3 through the on-premises data gateway. The gateway only makes outbound
  connections to Azure Relay, so it needs no inbound port
  ([communication settings](https://learn.microsoft.com/en-us/data-integration/gateway/service-gateway-communication)).
  Spark notebooks cannot use the gateway, which is why writes use the MPE path.
- **DNS.** The lab has one private DNS zone per hostname, each with one A record, linked to the lab VNet only
  (`infra/main.bicep`), plus one for Key Vault. They serve the VMs; Fabric uses its own resolution through the MPE.
- **Firewalls.** Network security groups (NSGs) sit on the VM network cards: the storage VM accepts 9000, 9001 and 8181
  only from the gateway VM, and administration goes through Bastion only. That least-privilege design is sound and
  needs no change for production.

## Limits the lab chose on purpose

Each row is a deliberate shortcut. The last column says what it costs you.

| Choice | Why the lab does it | What you give up |
|---|---|---|
| One Windows VM is both the gateway and the forwarder, and the only load balancer backend (`infra/main.bicep`, `infra/configure_gateway.ps1`) | One VM to deploy, explain and delete | A reboot or patch stops both reads and writes; the load balancer has no second instance to use. Microsoft's guidance: "For production, use multiple forwarder VMs in an availability set / zone with LB distributing" (documented) |
| The forwarder is `netsh interface portproxy`, run by the Windows IP Helper service | Already on the gateway VM, no extra software | Microsoft's pattern is a small Linux VM with `iptables` rules. I found no Microsoft statement of throughput or connection limits for `portproxy`. Measured: it relayed a server-side close and carried a kept-alive connection for 16 minutes, but its throughput and connection ceiling were not tested |
| Clients do not send TCP keepalives | Defaults of the notebook libraries | Measured: the Private Link Service closed an idle connection at 282 seconds (about 4.7 minutes). An HTTP client that keeps an idle pooled connection longer than that finds it closed ([measurements](#measured-in-this-lab)) |
| The load balancer health probe only checks that the forwarder's port accepts connections | Same as Microsoft's example, which probes a reachable forwarder port | If the storage VM is down the probe still says healthy; the failure shows up as timeouts, not as a load balancer decision (lab design) |
| One NAT IP on the Private Link Service | Smallest valid configuration | Each NAT IP adds source ports for connections; a service supports up to eight, and Microsoft recommends having at least eight available in the subnet (documented) |
| Service visibility is `*` (when `polaris_fqdn` is set), with manual approval | Measured: Fabric sends each workspace's request from a subscription it owns, and that subscription differs between workspaces, so there is no single subscription to list ([measurements](#measured-in-this-lab)) | Anyone who can name the service can send a request. Approval is manual, and that is the control that matters: check that the workspace ID at the start of the connection name is one you expect |
| One port (9000, 8181) or hostname per service, two hostnames in the MPE | Two services, two ports | Adding a service means a load balancer rule and probe, an NSG rule, a port proxy rule and a DNS record, and a new MPE, because an existing MPE cannot be changed (measured: [one MPE per service per workspace](#measured-in-this-lab)). An MPE accepts at most 20 hostnames. See [scaling](#scaling-the-numbers) |
| One flat VNet, no hub, no firewall, no user-defined routes | Nothing else to route through | Enterprises place the forwarder in a hub-and-spoke landing zone; this lab does not fit one as is |
| Private DNS zones linked to the lab VNet only | Enough for one VNet | Nothing outside the VNet resolves these names, and there is no DNS Private Resolver or on-premises resolution path |
| Outbound access is open through the NAT gateway, with no outbound NSG rules | The VMs need Docker, apt, Entra and Azure Relay | Any VM can reach the whole internet. The lab does not claim that data cannot leave |
| Workspace outbound access protection (OAP) is off | The notebooks call PyPI and Entra | See [outbound protection](#outbound-protection-and-what-it-breaks-here) |
| Private CA, TLS pass-through, manual rotation (`scripts/rotate_tls.py`) | Hostname-verified TLS without a public certificate | The CA bundle is embedded in each notebook and the gateway's trust store; rotation is a multi-step manual job |
| No diagnostic settings, flow logs or alerts | Keeps cost and deployment small | Nobody is told when a probe fails or a connection drops |
| Proxy protocol is off (`enableProxyProtocol: false`) | The forwarder and the storage servers cannot parse its header | The storage VM sees only the Private Link NAT IP, not which workspace connected |
| No ExpressRoute or VPN; the on-premises route is not tested | Needs hardware, circuits or a VPN peer | See [to on-premises infrastructure](architecture.md#from-the-azure-lab-to-on-premises-infrastructure) |
| MPE approval, gateway registration and TLS rotation are manual | One-off setup | Friction at scale |

## Lab versus production

| Area | Lab today | Production |
|---|---|---|
| Forwarder | One Windows VM, `netsh portproxy`, shared with the gateway | Two or more Linux VMs in different availability zones, ideally a scale set, with `iptables` DNAT and MASQUERADE (Microsoft's pattern) or an L4 proxy that also gives metrics |
| Load balancer | Standard, one backend | Standard, at least two backends in different zones, health probes that reflect the real target |
| Private Link Service | One NAT IP, visibility `*`, manual approval | Up to eight NAT IPs; visibility left open (it cannot be narrowed, because Fabric's requesting subscriptions vary), so every connection is approved by hand or by a script that checks the workspace ID, and none is approved automatically; proxy protocol only with a parser in place |
| Data gateway | One standard gateway on the forwarder VM | A gateway cluster of at least two members on separate VMs, not on the forwarder (clusters need user-based authentication, as [setup](setup.md#experimental-dedicated-lab) notes) |
| Topology | One flat VNet | Hub-and-spoke or Virtual WAN; forwarders and the Private Link Service in a connectivity or workload spoke; ExpressRoute or VPN in the hub |
| DNS | Per-hostname private zones, lab VNet only | Central private zones plus Azure DNS Private Resolver in the hub, with forwarding rules to and from on-premises DNS |
| Egress | NAT gateway, open | Firewall with an allow list and a default route through it |
| Fabric outbound | Not restricted | Workspace outbound access protection with managed private endpoints and data connection rules |
| Fabric inbound | Public | Tenant or workspace private links when the organization requires private access into Fabric |
| Monitoring | None | Load balancer metrics with alerts, VNet flow logs, Fabric audit logs, gateway and forwarder health |
| Certificates | Private CA, manual rotation | Enterprise CA with automated renewal and a distribution process for the trust bundle |
| Operations | Manual | Patch windows, failover drills, approval process, documented runbooks |

## Measured in this lab

On 1 January 2027 I ran these checks against the running lab (Sweden Central, a Fabric F8 capacity) and against
temporary workspaces that were deleted afterwards. Each is one run, not a benchmark. Every test workspace, managed
private endpoint, notebook and connection it created was removed, and the lab's existing approved connection was not
touched.

| Question | What I did | Result |
|---|---|---|
| Which subscription sends Fabric's connection request? | Read the Private Link Service's connections, then created managed private endpoints from three workspaces on one capacity | The private endpoint behind each request lives in a subscription Fabric owns. The three workspaces used **two different** subscriptions |
| Can one workspace have two MPEs to the same Private Link Service? | Created a second MPE with a different name and hostname | **No.** The API answers `400 DuplicateTargetPrivateLinkResourceId`: "Private Endpoint with the specified resource and group ID already exists." Learn does not mention this |
| Can several workspaces use one Private Link Service? | Created one MPE in each of two more workspaces | Yes. Each creates its own connection, pending until approved; nothing flows before approval. An MPE reached *Succeeded* with a *Pending* connection in about three minutes. Deleting the MPE in Fabric also removed its pending connection from the service |
| Is the 20-hostname limit enforced? | Created MPEs with 21 and then 20 hostnames | 21: `400 UnknownError`, "An unexpected error occurred while processing the request", which does not say why. 20: accepted |
| How long does an idle connection survive on the path to the **S3 service**? | From a temporary Fabric Python notebook, through the MPE, opened TLS connections idle for 240 to 960 seconds, with and without TCP keepalives every 120 seconds | All eight were closed at **75 seconds**, with and without keepalives. Connecting from the storage VM itself gives the same 75 seconds: RustFS closes idle connections, so it hides any shorter limit on the path |
| How long does an idle connection survive on the path to the **Polaris service**? | Same test. The same connections made from the storage VM itself stayed open for 960 seconds, so Polaris does not close them | Without keepalives, open at 240 seconds, **closed by the service at 282 seconds** (the connection was actively closed, not silently dropped; the probe cannot tell a FIN from an RST). With keepalives every 120 seconds, all open after 960 seconds |
| Was the load balancer healthy during the tests? | Azure Monitor availability metrics | 100% for both the health probe and the data path |

What this tells you:

- **The Private Link Service limit is real, and it is the one that bites.** Learn says about five minutes; the lab
  closed at 282 seconds. The load balancer's own 15-minute timeout in `infra/main.bicep` is never reached, so changing
  it, or enabling TCP reset on it, would not help this path. The service closed the connection actively rather than
  dropping it silently, so a client that checks a pooled connection before reusing it should reconnect without an
  error (not tested). Keepalives below about four minutes, or a pool that
  drops idle connections sooner, avoid the problem. I did not test pyiceberg, Spark's REST catalog client or the
  dbt adapters' connection pools.
- **For S3 the question does not arise.** RustFS closes an idle connection after 75 seconds, so S3 clients already have
  to handle that. Another S3-compatible service may behave differently; measure it.
- **The port proxy relayed both events without adding a limit.** It passed on RustFS's close, and a connection with
  keepalives stayed open for 16 minutes through it. Its throughput and connection ceiling remain untested.
- **Narrowing Private Link Service visibility to "the Fabric subscription" cannot work.** Fabric spreads workspaces
  across subscriptions it owns and publishes no list. The same goes for auto-approval. Manual approval, checked against
  the workspace ID that starts each connection name, is the control.
- **One MPE per service per workspace, no edit.** Every hostname a workspace needs from a service goes into that one
  MPE at creation, at most 20. Adding one later means deleting and recreating the MPE, with the 15-minute wait Learn
  documents and a new approval.

To repeat the idle tests, run [`scripts/tls_idle_probe.py`](../scripts/tls_idle_probe.py). To go through the MPE it must
run inside Fabric, so paste it into a temporary Python notebook in the workspace that owns the MPE, call it with the
service's hostname as `--connect` and `--sni`, write the output to the attached Lakehouse, and delete the notebook
afterwards. The script prints one JSON line per connection and needs no packages. Use a service that does not close idle
connections itself, as Polaris does here.

## Scaling: the numbers

These are Microsoft's published limits, with this lab's measurements added where they exist. Check the linked pages
before you rely on a number.

| What | Limit | Source |
|---|---|---|
| Hostnames (`targetFQDNs`) in one MPE request | Up to 20 (measured: 21 rejected, 20 accepted) | [MPE guide](https://learn.microsoft.com/en-us/fabric/security/connect-to-on-premise-sources-using-managed-private-endpoints) |
| MPEs from one workspace to one Private Link Service | One (measured); the Fabric API has no update operation | [MPE REST API](https://learn.microsoft.com/en-us/rest/api/fabric/core/managed-private-endpoints) |
| NAT IP configurations per Private Link Service | Up to 8 | [Private Link service](https://learn.microsoft.com/en-us/azure/private-link/private-link-service-overview) |
| Private Link Service idle timeout | About 5 minutes; clients should send TCP keepalives sooner. Measured: an idle connection was closed at 282 seconds, and one with keepalives every 120 seconds was still open after 960 | same |
| Private Link Services per Standard load balancer, per subscription | 8, 800 | [Azure limits](https://learn.microsoft.com/en-us/azure/azure-resource-manager/management/azure-subscription-service-limits) |
| Private endpoint connections per Private Link Service | 1,000 | same |
| Subscriptions in a Private Link Service visibility list | 100 | same |
| Load balancer idle timeout | 4 to 100 minutes; default is 4 | [TCP reset and idle timeout](https://learn.microsoft.com/en-us/azure/load-balancer/load-balancer-tcp-reset) |
| Gateway cluster members | Up to 10 | [Gateway clusters](https://learn.microsoft.com/en-us/data-integration/gateway/service-gateway-high-availability-clusters) |
| Fabric capacity for managed private endpoints | Fabric capacities only, including trials | [MPE overview](https://learn.microsoft.com/en-us/fabric/security/security-managed-private-endpoints-overview) |
| Spark session start once a workspace has a managed VNet | Starter pools are disabled; custom pools take about 3 to 5 minutes | [Managed VNets](https://learn.microsoft.com/en-us/fabric/security/security-managed-vnets-fabric-overview) |
| After deleting an MPE | Wait at least 15 minutes before recreating it to the same resource | MPE overview |
| `Standard_D4s_v5` (the lab's gateway VM size) | Listed network ceiling 12,500 Mbps; an upper limit, not a guarantee | [Dsv5 series](https://learn.microsoft.com/en-us/azure/virtual-machines/sizes/general-purpose/dsv5-series) |

What a new source costs in this design: one hostname in the MPE, one port or hostname on the load balancer, one forwarder
mapping, one NSG rule and one DNS record. At two services that is cheap. At dozens of sources it is the limit, because
a plain TCP forwarder cannot see the hostname inside TLS and picks its target by port.

The 20-hostname limit is enforced, and a workspace can have only one MPE per Private Link Service, so one workspace can
reach at most 20 hostnames through one service (measured, see [below](#measured-in-this-lab)). Because an MPE cannot be
edited, adding a hostname to a full or existing MPE means deleting and recreating it, with Microsoft's 15-minute wait and
a new approval.

Options to stay under the cap (design ideas, not validated here): put several services behind one hostname on different
ports; use several Private Link Services (each needs its own MPE and, by inference, gets its own 20 hostnames; not
tested) split by data product or workspace; or ingest the long tail of sources with Mirroring or Copy jobs instead of
exposing them.

## Outbound protection and what it breaks here

Workspace outbound access protection (OAP) blocks a workspace's outbound connections by default and lets you allow
specific ones through managed private endpoints (Data Engineering and OneLake) or data connection rules (Data Factory,
gateways and other workloads). It is the Fabric control that actually stops a notebook from sending data to the
internet. The MPE alone only adds a private path. This lab does not enable OAP.

Prerequisites (documented, [set up OAP](https://learn.microsoft.com/en-us/fabric/security/workspace-outbound-access-protection-set-up)
and the [overview](https://learn.microsoft.com/en-us/fabric/security/workspace-outbound-access-protection-overview)):
the workspace is on a paid Fabric F capacity (trials are not supported); a tenant admin enables **Configure
workspace-level outbound network rules**; `Microsoft.Network` is re-registered on the subscription; the setting can take
up to 15 minutes to apply; and a workspace containing unsupported items cannot enable it until they are removed.

With OAP on, Learn says Spark clusters cannot reach the public internet, including `pip install` from PyPI and
`https://login.microsoftonline.com`
([data engineering](https://learn.microsoft.com/en-us/fabric/security/workspace-outbound-access-protection-data-engineering)).
What that means for this repo (none of it tested here):

| Dependency | Where | Under OAP | Fix |
|---|---|---|---|
| PyPI libraries in the Spark environment (pyiceberg, dbt-core, dbt-spark, openlineage-dbt) | `fabric/environments/inventory_env_medallion/Libraries/PublicLibraries/environment.yml` | Blocked | Upload wheel files to the environment, or host a private PyPI mirror reached through an MPE |
| `%pip install` at run time in the Polars notebook | `fabric/notebooks/inventory_nb_000_medallion_polars.ipynb` | Blocked | Same, and remove the run-time install |
| Entra token endpoint for run evidence (v2.5) | `lineage/run_evidence.py` | Blocked (Entra is a public endpoint, and I know of no way to reach it through an MPE) | Needs a redesign of how the evidence writer gets its S3 credentials |
| S3 and Polaris writes | MPE to the Private Link Service | Expected to keep working, because the MPE is the allow mechanism | Verify in a scratch workspace first |
| Key Vault secrets | MPE to the vault | Expected to keep working | Verify in a scratch workspace first |
| OneLake shortcuts through the gateway | Shortcut connection | Learn says shortcuts to external locations can be allowed with a data connection rule, and gateways can be allowed in the gateway connection policies | Verify that an S3-compatible gateway connection is covered |
| Git integration | Workspace settings | Blocked by default | Turn on **Allow Git integration** if needed |

## Building the enterprise-grade version

This is a design to follow, not something the repo deploys. Where this page could not verify a detail, it says so.

### 1. Landing zone

Put the forwarder tier, the load balancer and the Private Link Service in a spoke that is peered to a hub. The hub owns
ExpressRoute or VPN, DNS and, if required, the firewall. Microsoft's
[Private Link in a hub-and-spoke network](https://learn.microsoft.com/en-us/azure/architecture/networking/guide/private-link-hub-spoke-network)
describes the general pattern for private endpoints; it does not cover a Private Link Service, so placing this tier in a
spoke is this page's design, not a Microsoft reference architecture.
Give the Private Link Service its own subnet with room for eight NAT IPs. Choose address ranges that do not overlap
with on-premises networks: the lab's `10.76.0.0/16` may. `scripts/deploy_lab.py` stops with an error when Azure
Virtual Network Manager security-admin rules apply to the lab VNet, or when it cannot read them, so a governed landing
zone needs its own deployment code.

### 2. Forwarder tier

Replace the Windows port proxy with at least two Linux forwarder VMs, spread across availability zones (a flexible
scale set works well) and placed in the load balancer's backend pool. Microsoft's commands for a forwarder, with this
lab's port and a placeholder target, are:

```bash
sudo sysctl -w net.ipv4.ip_forward=1
sudo iptables -t nat -A PREROUTING -i eth0 -p tcp --dport 9000 -j DNAT --to-destination <target-ip>:9000
sudo iptables -t nat -A POSTROUTING -j MASQUERADE
```

Make the rules persistent, and restrict NSGs to the service ports from the Private Link subnet plus management from
Bastion. Microsoft notes a small VM is usually enough and to monitor it when many concurrent sessions are expected
(documented). Its example probes a port on the forwarder; a probe of the real target needs an L4 proxy such as HAProxy
or a small local health listener (design idea, not tested here). Use Azure Update Manager for patching. Keep the gateway
off these VMs.

### 3. Private Link Service

- **NAT IPs.** Use up to eight; the lab's single IP is in `infra/main.bicep`. This snippet replaces the
  `privateLinkNatIp` variable and the single `ipConfigurations` entry of the service. It compiles against the lab
  template; adding NAT IPs to an existing service in place is not tested here:

  ```bicep
  var privateLinkNatIps = [for i in range(0, 8): '10.76.2.${5 + i}']
  // ...
    ipConfigurations: [for (ip, i) in privateLinkNatIps: {
      name: 'private-link-nat-${i + 1}'
      properties: {
        primary: i == 0
        privateIPAddress: ip
        privateIPAddressVersion: 'IPv4'
        privateIPAllocationMethod: 'Static'
        subnet: { id: '${vnet.id}/subnets/${privateLinkSubnetName}' }
      }
    }]
  ```

- **Visibility and auto-approval.** Learn lets you restrict visibility to subscription IDs and auto-approve a subset,
  and the Fabric MPE guide suggests defining auto-approval subscription IDs for trusted Fabric tenants.
  That does not work for Fabric: measured in this lab, the private endpoint behind a workspace's MPE lives in a
  Fabric-owned subscription, and three workspaces on one capacity used two different subscriptions. Neither Learn nor
  Fabric publishes a list to allow, so a narrowed list would block some new workspaces without warning, and
  auto-approval has the same problem. Keep visibility open and approve each connection deliberately. The connection
  name starts with the workspace ID, so a reviewer (or a script) can check it against the workspaces you expect:
  `az network private-link-service show` lists each connection with its private endpoint ID.
- **Idle timeout.** Measured in this lab: the service closed an idle connection at 282 seconds, and keepalives every
  120 seconds kept one open for 16 minutes. Have clients send TCP keepalives every two minutes or so, or keep their
  connection pools' idle time below four minutes. The service closes the connection actively, and the load balancer's
  own timeout is never reached, so do not lower it or enable TCP reset on it for this purpose. Revisit that if a
  different path puts a device that drops connections silently between the service and the forwarder.
- **One MPE per service per workspace.** Plan each workspace's hostnames for one service up front (at most 20), or
  expect to delete and recreate its MPE.
- **Proxy protocol v2.** It carries the source address and the private endpoint's link ID, but the backend must parse
  it, and Learn warns that enabling it on one Private Link Service affects every service that shares the load balancer or
  backend pool and that health probes then carry the header. The lab's forwarder and storage servers do not parse it. Use
  it only behind a proxy that does (documented).

### 4. DNS

Use central private DNS zones linked to the hub and spokes, and Azure DNS Private Resolver in the hub with forwarding
rules to and from on-premises DNS
([overview](https://learn.microsoft.com/en-us/azure/dns/dns-private-resolver-overview); DNS resolution between Azure and
on-premises needs ExpressRoute or VPN). Decide who owns the zone for each hostname. Fabric resolves MPE hostnames through
the MPE, so on-premises DNS matters for the gateway and for any forwarder that targets a name.

### 5. Data gateway

Run a gateway cluster of at least two members on separate VMs in different zones, never on a forwarder VM
([clusters](https://learn.microsoft.com/en-us/data-integration/gateway/service-gateway-high-availability-clusters)).
If a firewall controls egress, allow the endpoints in
[communication settings](https://learn.microsoft.com/en-us/data-integration/gateway/service-gateway-communication):
outbound TCP 80, 443, 1433, 5671, 5672 and 9350-9354, including `*.servicebus.windows.net`. Azure Relay behind Private
Link is not supported for the gateway
([Azure Relay](https://learn.microsoft.com/en-us/data-integration/gateway/service-gateway-azure-relay)), so the gateway
reaches the relay over a public path, which a firewall must allow (my reading of that page).

### 6. Outbound control

Replace open NAT egress with a firewall and a default route through it, and allow only what the VMs need (the lab's VMs
use Docker and apt for setup, Entra for RustFS, and Azure Relay for the gateway). In Fabric, enable OAP, create MPEs for
every approved destination, ship libraries as wheels or through a private mirror, and redesign the Entra token path
(see the table above).

### 7. Inbound access to Fabric

Private links (tenant or workspace level) protect traffic **into** Fabric. They do not secure traffic from Fabric to
your data sources
([private links overview](https://learn.microsoft.com/en-us/fabric/security/security-private-links-overview)). They are
a separate decision from the MPE and OAP.

### 8. Monitoring and operations

- **Load balancer.** Alert on **Data Path Availability** and **Health Probe Status** (use the Average aggregation)
  ([diagnostics](https://learn.microsoft.com/en-us/azure/load-balancer/load-balancer-standard-diagnostics)). Bandwidth
  metrics do not capture traffic that reaches an internal load balancer through a user-defined route.
- **Flow logs.** Use virtual network flow logs. NSG flow logs retire on 30 September 2027 and can no longer be created
  ([NSG flow logs](https://learn.microsoft.com/en-us/azure/network-watcher/nsg-flow-logs-overview)).
- **Fabric.** Audit MPE creation, approval and deletion, and review approvals periodically.
- **Routine.** Certificate expiry, gateway cluster member health, forwarder CPU and connection counts, patch windows and
  a failover drill (stop one forwarder during a write and time the recovery).

### 9. Certificates

Use an enterprise CA with automated renewal. Decide how the trust bundle reaches the gateway and the notebooks, and plan
for the notebooks to be rebound when the CA changes. The lab's
[rotation steps](setup.md#renew-or-rotate-tls-certificates) show what has to change.

### 10. On-premises route

Connect the hub to on-premises with ExpressRoute or a site-to-site VPN, and confirm routing in both directions, DNS,
firewalls and TLS. The forwarder's MASQUERADE rule makes replies return through it, which simplifies on-premises
routing. The lab did not test any of this. Private Link Service Direct Connect can reach a static private IP without a
load balancer or forwarder, but it is in preview, has a regional list that excluded Sweden Central when last checked,
needs a static destination, and is charged per resource. It also cannot reach on-premises through a peered network's
ExpressRoute gateway: the service and the gateway must be in the same virtual network, which conflicts with the
hub-and-spoke layout in step 1 until Microsoft lifts that limit
([Direct Connect](https://learn.microsoft.com/en-us/azure/private-link/configure-private-link-service-direct-connect)).
It is still the target of an MPE, so the 20-hostname limit on the MPE request appears to still apply (an inference, not
stated on Learn).

### 11. Before calling it production

Run these yourself, because the lab has not: a forwarder failover (stop one forwarder during a write and time the
recovery), forwarder throughput at your data volume, OAP enabled in a scratch workspace with an S3 write and a gateway
shortcut, and the on-premises route with real DNS. The [measurements](#measured-in-this-lab) already cover the idle
timeout, a second workspace on the same service and the hostname limit; repeat the idle test with your own clients and
server, because the server's own idle timeout can hide the network's.

## Terms

- **VNet:** your private network in Azure, divided into subnets.
- **NSG (network security group):** an allow and deny rule list on a subnet or network card.
- **NAT gateway:** lets VMs in a subnet reach the internet through shared public IPs.
- **Private Link Service (PLS):** publishes a service in your VNet so another party can connect privately.
- **Managed private endpoint (MPE):** Fabric's side of that connection, created in a Fabric workspace and approved on
  your side.
- **Load balancer (Standard, internal):** spreads connections across backend VMs and checks their health; with one
  backend it provides no redundancy.
- **NAT IP (on a PLS):** the address your backend sees for every consumer; more NAT IPs mean more source ports.
- **Forwarder:** a program that accepts a connection and relays it to another address, such as `netsh portproxy` or
  `iptables` DNAT.
- **TLS pass-through:** the forwarder relays the encrypted stream without decrypting it.
- **SNI:** the hostname sent in clear at the start of TLS; a plain TCP forwarder cannot use it, an SNI-aware proxy can.
- **FQDN:** a full hostname such as `s3.example.com`; an MPE request lists at most 20.
- **Private DNS zone / DNS Private Resolver:** private name records visible in linked VNets, and a managed service that
  forwards DNS queries between Azure and on-premises.
- **Hub-and-spoke:** a central hub VNet (firewall, VPN or ExpressRoute, DNS) peered to workload spoke VNets.
- **UDR (user-defined route):** a routing rule that sends traffic through a firewall or appliance.
- **OAP (workspace outbound access protection):** a Fabric setting that blocks a workspace's outbound traffic unless
  allowed.
- **On-premises data gateway:** an agent that connects out to Azure Relay so Fabric can reach data it cannot reach
  directly.
- **AVNM:** Azure Virtual Network Manager, whose security-admin rules are evaluated before NSG rules.
- **TCP keepalive / idle timeout:** small "still here" packets, and how long the network keeps a quiet connection. In
  this lab the Private Link Service closed a quiet connection at 282 seconds.
