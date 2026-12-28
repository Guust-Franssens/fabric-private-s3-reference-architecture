# Architecture

## Rehearsed v1 baseline

The tagged `v1.0.0` rehearsal used two Azure VMs: a Windows VM for the on-premises data gateway and TCP forwarder,
and a Linux VM running MinIO. The notebook wrote Delta tables to MinIO through a Fabric managed private endpoint,
Azure Private Link Service and an internal load balancer. The lab was manually configured and recovered. This
demonstrates a private S3 path in Azure, not writeback to a physical on-premises server.

The editable [logo-based SVG](architecture.svg), also available as a [high-resolution PNG](architecture.png)
and a simpler [Excalidraw schematic](architecture.excalidraw), shows the **v2.2 design**:

- **VM 1:** Windows on-premises data gateway plus a separate TCP forwarder.
- **VM 2:** RustFS for Iceberg data, Polaris for the REST Catalog, and PostgreSQL on a private service network.
- **Fabric:** a schema-enabled Lakehouse, read-only Iceberg table shortcuts and a Spark/PyIceberg notebook.
- **Azure networking:** a Standard Load Balancer and Private Link Service. A new lab with `polaris_fqdn` uses the
  same private frontend and Windows forwarder for S3 on `9000` and Polaris on `8181`.

V1 ran, reset and replayed in the dedicated two-VM Azure lab. Its five Delta tables were independently read through
gateway-backed schema shortcuts after each run.

## V2: Iceberg and Polaris

V2 changes the writer and catalog, not the existing synthetic data or Bronze/Silver/Gold business
transformations. PyIceberg writes Iceberg data files to S3 over the private route and commits
table metadata through the Polaris Iceberg REST Catalog. Polaris uses PostgreSQL for persistent catalog state;
PostgreSQL must remain private to the Linux service network.

The [disposable routing probe](polaris-v2-development-spec.md#disposable-connectivity-experiment) first verified
private DNS and TLS to both hostnames through one managed private endpoint. A dedicated two-VM v2 lab then ran the
notebook end to end over that route. The tagged Delta lab stays on the S3-only route.

The v2 flows are:

1. **Catalog and data writes:** Fabric reaches Polaris on TLS port `8181` and S3 on TLS port `9000` through
   the managed private endpoint, Private Link Service, load balancer and TCP forwarder. Table IO uses only the
   short-lived S3 credentials that Polaris vends through STS; the notebook refuses any static-key fallback.
2. **OneLake reads:** individual Iceberg table shortcuts read the storage path independently of Polaris.
   OneLake does not consult the catalog or inherit Polaris permissions. Do not describe this path as catalog
   federation or authorization through Polaris. The notebook's final, non-fatal check records whether each table
   shortcut shows the committed Polaris snapshot and row count.

In **v2.1**, `Files/staging` and the five Iceberg shortcuts share one gateway connection. Its S3 access key
ID is `inventory-reader`. Fabric uses a [Key Vault reference](setup.md#v21-key-vault-backed-gateway-reader)
for the secret access key. The reference uses delegated OAuth, so the authorizing identity must retain vault
access. This is separate from the notebook's Polaris client credentials and the temporary keys Polaris issues.

Keep v2 objects under the separate `iceberg/` prefix. Reset must not touch v1 Delta objects, staging files or
unknown objects. In the original MinIO lab, a Fabric run committed all five tables; the notebook's independent
Polaris readback confirmed contents and snapshots; OneLake table shortcuts and the SQL analytics endpoint returned
the same rows (146, 1, 144, 6 and 7, with 373 proposed units); and reset, replay and a Polaris restart preserved
the results. The SQL analytics endpoint listed the tables only after a metadata refresh. The Fabric deployment
helper still requires the explicit `--polaris-route-verified` attestation for each new lab.

## V2.2: RustFS on the same private endpoint

The [switch procedure](setup.md#switch-an-existing-v21-lab) preserves the VM names, DNS, ports, private
endpoints, TLS trust, Fabric principal and gateway reader. Only the S3 implementation and its provisioning
change. RustFS uses an empty persistent volume; it never mounts MinIO data. The synthetic inputs are reseeded.
Polaris runs against a verified copy of its stopped PostgreSQL volume. Only that copy loses the five old
registrations, without purging the underlying objects. The old volume and MinIO store stay paired for rollback.
OneLake maintains its virtual Delta log separately. Restoring the original pair does not restore that log.
In the [two-VM rehearsal](setup.md#v22-rehearsal-results), SQL still requested files from the newer store
after rollback, even though OneLake could read the restored Iceberg files directly.

Storage setup owns IAM, not the Polaris service. Only the gateway reader can read staging among the three
application users. The reset identity can inspect versioning and list Iceberg paths, not delete files.
Polaris uses a regular IAM user restricted to `iceberg/` for STS and catalog-managed file operations.

## V1 Delta read and write paths

**Read:** the v1 Lakehouse exposes `Files/staging` and the three layer schema shortcuts using an S3-compatible
connection through the on-premises data gateway. The gateway must be able to reach MinIO over HTTPS. The shortcut
connection uses a read-only identity.

**Write:** the v1 notebook processes the synthetic data with Spark and uses Delta-rs on the driver to write directly to
the S3 endpoint. Fabric resolves the S3 hostname through its managed private endpoint, then traffic passes through
Private Link Service, the load balancer and VM 1's TCP forwarder to VM 2. A separate S3 identity can write only
the demo output prefixes. The gateway does not forward these notebook writes.

The forwarder must pass TLS through without changing the S3 hostname or signed request. The certificate presented by
MinIO must match the hostname used by both clients. Install the public CA in the gateway's trust store and supply
it to the notebook; never copy a private key into the notebook. DNS, private endpoint approval, routing, firewall
rules and load-balancer health probes must all be checked in the actual deployment.

## From the Azure lab to on-premises infrastructure

The diagram groups services by who runs them. In the lab, two Azure VMs stand in for customer-managed servers.
An organization can host the data gateway, S3-compatible storage, Polaris and PostgreSQL on premises. In this
pattern, Private Link Service, the internal load balancer and its TCP forwarder stay in Azure. The forwarder
shares VM 1 with the gateway only in the lab.

To reach on-premises S3 and Polaris, the forwarder needs a private route such as a site-to-site VPN or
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
registration, Key Vault reference selection, private endpoint approval and shortcuts remain manual. The helpers do not delete
the workspace or resource group; inspect the dedicated lab before following the manual cleanup steps.

Repeat the notebook run, independent five-table read, scoped reset and replay in each new environment. The Azure lab
rehearsal does not establish that the same network path works against a physical on-premises system.

## References

- [OneLake shortcuts](https://learn.microsoft.com/en-us/fabric/onelake/onelake-shortcuts)
- [S3-compatible shortcuts](https://learn.microsoft.com/en-us/fabric/onelake/create-s3-compatible-shortcut)
- [Private Link Service](https://learn.microsoft.com/en-us/azure/private-link/private-link-service-overview)
