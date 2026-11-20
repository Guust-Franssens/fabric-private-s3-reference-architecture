# Architecture

## What was rehearsed

The original rehearsal used **one Azure VM** for both the on-premises data gateway and MinIO. Its notebook wrote to
that VM through a Fabric managed private endpoint, Azure Private Link Service and an internal load balancer. The
VM was the S3 server, not a forwarder to another machine. That earlier setup demonstrated private S3 write/readback
in Azure, not writeback to a physical on-premises server.

The editable [logo-based SVG](architecture.svg), also available as a [high-resolution PNG](architecture.png)
and a simpler [Excalidraw schematic](architecture.excalidraw), shows the **two-VM lab**:

- **VM 1:** Windows on-premises data gateway plus a separate TCP forwarder.
- **VM 2:** MinIO serving an S3-compatible bucket. It represents the private data source, but is still in Azure.
- **Fabric:** a schema-enabled Lakehouse, read-only S3 shortcuts and one Spark notebook.
- **Azure networking:** a Standard Load Balancer and Private Link Service for the notebook's outbound connection.

The notebook ran in a dedicated two-VM Azure lab, was reset, and ran again. All five Delta tables were read
independently through the gateway-backed schema shortcuts after each run. Setup and recovery involved manual steps;
the experimental deployment helpers are not a verified hands-off recipe.

## Read and write are different connections

**Read:** the Lakehouse exposes `Files/staging` and the three layer schema shortcuts using an S3-compatible
connection through the on-premises data gateway. The gateway must be able to reach MinIO over HTTPS. The shortcut
connection uses a read-only identity.

**Write:** the notebook processes the synthetic data with Spark and uses Delta-rs on the driver to write directly to
the S3 endpoint. Fabric resolves the S3 hostname through its managed private endpoint, then traffic passes through
Private Link Service, the load balancer and VM 1's TCP forwarder to VM 2. A separate S3 identity can write only
the demo output prefixes. The gateway does not forward these notebook writes.

The forwarder must pass TLS through without changing the S3 hostname or signed request. The certificate presented by
MinIO must match the hostname used by both clients. Install the public CA in the gateway's trust store and supply
it to the notebook; never copy a private key into the notebook. DNS, private endpoint approval, routing, firewall
rules and load-balancer health probes must all be checked in the actual deployment.

Moving VM 2 to real on-premises infrastructure would also require a private route such as site-to-site VPN or
ExpressRoute, plus working DNS, firewalls, return routing and TLS. **That scenario has not been tested here.**
[Microsoft's Fabric networking guidance](https://learn.microsoft.com/en-us/fabric/security/connect-to-on-premise-sources-using-managed-private-endpoints)
describes the Private Link pattern for on-premises sources.

## Shortcut cache

The [OneLake shortcut cache](https://learn.microsoft.com/en-us/fabric/onelake/onelake-shortcuts#caching) supports
S3-compatible and gateway-backed shortcuts. In **Workspace settings → OneLake**, an authorized user can turn caching
on or off and reset the cache. Reset affects cached shortcut files across the workspace, not just this demo.

Turning the shortcut cache off does not prevent Spark from processing data or prove that no copies exist elsewhere.
This project does not change the workspace cache setting automatically.

## Direct Connect alternative

[Private Link Service Direct Connect](https://learn.microsoft.com/en-us/azure/private-link/configure-private-link-service-direct-connect)
can target a privately routable static IP without the load balancer and forwarding VM. The on-premises data gateway
is still needed for the shortcut read path.

As of 14 November 2026, Microsoft documents Direct Connect as **public preview**, with limited regions, a static
destination IP, at least two IP configurations, same-region restrictions and ExpressRoute limitations. Sweden
Central is not in the published preview-region list. The documentation also lists a charge of **$0.675 USD per
hour per Direct Connect resource** from 15 October 2026, before other charges. Check current availability, limitations
and pricing before choosing it. This repo does not provision or validate that alternative.

## Experimental deployment

The [setup guide](setup.md) describes the Bicep and Python/`fab` helpers. They default to a local plan and require
`--confirm` for deployment or recovery checks. They reuse an explicitly selected Fabric capacity, while gateway
registration, MinIO access setup, private endpoint approval and shortcuts remain manual. The helpers do not delete
the workspace or resource group; inspect the dedicated lab before following the manual cleanup steps.

Repeat the notebook run, independent five-table read, scoped reset and replay in each new environment. The Azure lab
rehearsal does not establish that the same network path works against a physical on-premises system.

## References

- [OneLake shortcuts](https://learn.microsoft.com/en-us/fabric/onelake/onelake-shortcuts)
- [S3-compatible shortcuts](https://learn.microsoft.com/en-us/fabric/onelake/create-s3-compatible-shortcut)
- [Private Link Service](https://learn.microsoft.com/en-us/azure/private-link/private-link-service-overview)
