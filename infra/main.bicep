targetScope = 'resourceGroup'

@description('Lab identifier used to tag resources for safe cleanup.')
param labId string

@description('Azure region for the lab.')
param location string = resourceGroup().location

@description('Windows gateway VM administrator name.')
param gatewayAdminUsername string

@description('Windows gateway VM administrator password. Provide it through a secure prompt or Key Vault reference.')
@secure()
param gatewayAdminPassword string

// Preserve the original VM, disk, NIC, parameter and output names across storage engine changes.
@description('Linux storage VM administrator name.')
param minioAdminUsername string

@description('OpenSSH public key used to access the Linux VM through Bastion.')
param minioSshPublicKey string

@description('Entra object ID of the operator who will manage lab secrets.')
param operatorObjectId string

@description('S3 hostname covered by the server certificate.')
param s3Fqdn string

@description('Size of the Windows gateway VM.')
param gatewayVmSize string = 'Standard_D4s_v5'

@description('Size of the Linux storage VM.')
param minioVmSize string = 'Standard_D2s_v5'

@description('Optional private Polaris hostname for a new v2 lab. Empty preserves the S3-only route.')
param polarisFqdn string = ''

var tags = {
  managedBy: 'fabric-private-s3-medallion-demo'
  labId: labId
}
var computeSubnetName = 'compute'
var privateLinkSubnetName = 'private-link'
var bastionSubnetName = 'AzureBastionSubnet'
var gatewayIp = '10.76.1.4'
var minioIp = '10.76.1.5'
var loadBalancerIp = '10.76.2.4'
var privateLinkNatIp = '10.76.2.5'
var loadBalancerName = 'inventory-private-lb'
var vaultName = 'kv-${uniqueString(resourceGroup().id)}'
var vaultSecretsUserRole = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', '4633458b-17de-408a-b874-0445c86b69e6')
var vaultSecretsOfficerRole = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'b86a8fe4-44ce-4948-aee5-eccb2c155cd7')
var polarisEnabled = !empty(polarisFqdn)
var polarisPort = 8181
var privateServices = concat([{ name: 's3', port: 9000 }], polarisEnabled ? [{ name: 'polaris', port: polarisPort }] : [])

resource natPublicIp 'Microsoft.Network/publicIPAddresses@2024-05-01' = {
  name: 'inventory-nat-ip'
  location: location
  tags: tags
  sku: {
    name: 'Standard'
  }
  properties: {
    publicIPAllocationMethod: 'Static'
  }
}

// Lab egress: the compute subnet shares one public IP and has no outbound rules. A production network would send
// egress through a firewall with an allow list (docs/networking.md).
resource natGateway 'Microsoft.Network/natGateways@2024-05-01' = {
  name: 'inventory-nat'
  location: location
  tags: tags
  sku: {
    name: 'Standard'
  }
  properties: {
    publicIpAddresses: [
      {
        id: natPublicIp.id
      }
    ]
  }
}

resource vnet 'Microsoft.Network/virtualNetworks@2024-05-01' = {
  name: 'inventory-vnet'
  location: location
  tags: tags
  properties: {
    addressSpace: {
      addressPrefixes: [
        '10.76.0.0/16'
      ]
    }
    subnets: [
      {
        name: bastionSubnetName
        properties: {
          addressPrefix: '10.76.0.0/26'
        }
      }
      {
        name: computeSubnetName
        properties: {
          addressPrefix: '10.76.1.0/24'
          natGateway: {
            id: natGateway.id
          }
        }
      }
      {
        name: privateLinkSubnetName
        properties: {
          addressPrefix: '10.76.2.0/24'
          privateLinkServiceNetworkPolicies: 'Disabled'
        }
      }
    ]
  }
}

resource bastionPublicIp 'Microsoft.Network/publicIPAddresses@2024-05-01' = {
  name: 'inventory-bastion-ip'
  location: location
  tags: tags
  sku: {
    name: 'Standard'
  }
  properties: {
    publicIPAllocationMethod: 'Static'
  }
}

resource bastion 'Microsoft.Network/bastionHosts@2024-05-01' = {
  name: 'inventory-bastion'
  location: location
  tags: tags
  sku: {
    name: 'Standard'
  }
  properties: {
    enableTunneling: true
    ipConfigurations: [
      {
        name: 'bastion-ipconfig'
        properties: {
          subnet: {
            id: '${vnet.id}/subnets/${bastionSubnetName}'
          }
          publicIPAddress: {
            id: bastionPublicIp.id
          }
        }
      }
    ]
  }
}

resource gatewayNsg 'Microsoft.Network/networkSecurityGroups@2024-05-01' = {
  name: 'inventory-gateway-nsg'
  location: location
  tags: tags
  properties: {
    securityRules: concat([
      {
        name: 'allow-bastion-rdp'
        properties: {
          priority: 100
          direction: 'Inbound'
          access: 'Allow'
          protocol: 'Tcp'
          sourceAddressPrefix: '10.76.0.0/26'
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRange: '3389'
        }
      }
      {
        name: 'allow-private-link-s3'
        properties: {
          priority: 110
          direction: 'Inbound'
          access: 'Allow'
          protocol: 'Tcp'
          sourceAddressPrefix: '10.76.2.0/24'
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRange: '9000'
        }
      }
      {
        name: 'allow-load-balancer-probe'
        properties: {
          priority: 120
          direction: 'Inbound'
          access: 'Allow'
          protocol: 'Tcp'
          sourceAddressPrefix: 'AzureLoadBalancer'
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRange: '9000'
        }
      }
      {
        name: 'deny-other-inbound'
        properties: {
          priority: 4096
          direction: 'Inbound'
          access: 'Deny'
          protocol: '*'
          sourceAddressPrefix: '*'
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRange: '*'
        }
      }
    ], polarisEnabled ? [
      {
        name: 'allow-private-link-polaris'
        properties: {
          priority: 130
          direction: 'Inbound'
          access: 'Allow'
          protocol: 'Tcp'
          sourceAddressPrefix: '10.76.2.0/24'
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRange: string(polarisPort)
        }
      }
      {
        name: 'allow-polaris-probe'
        properties: {
          priority: 140
          direction: 'Inbound'
          access: 'Allow'
          protocol: 'Tcp'
          sourceAddressPrefix: 'AzureLoadBalancer'
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRange: string(polarisPort)
        }
      }
    ] : [])
  }
}

resource minioNsg 'Microsoft.Network/networkSecurityGroups@2024-05-01' = {
  name: 'inventory-minio-nsg'
  location: location
  tags: tags
  properties: {
    securityRules: [
      {
        name: 'allow-bastion-ssh'
        properties: {
          priority: 100
          direction: 'Inbound'
          access: 'Allow'
          protocol: 'Tcp'
          sourceAddressPrefix: '10.76.0.0/26'
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRange: '22'
        }
      }
      {
        name: 'allow-gateway-s3'
        properties: {
          priority: 110
          direction: 'Inbound'
          access: 'Allow'
          protocol: 'Tcp'
          sourceAddressPrefix: gatewayIp
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRanges: concat([
            '9000'
            '9001'
          ], polarisEnabled ? [string(polarisPort)] : [])
        }
      }
      {
        name: 'deny-other-inbound'
        properties: {
          priority: 4096
          direction: 'Inbound'
          access: 'Deny'
          protocol: '*'
          sourceAddressPrefix: '*'
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRange: '*'
        }
      }
    ]
  }
}

resource loadBalancer 'Microsoft.Network/loadBalancers@2024-05-01' = {
  name: loadBalancerName
  location: location
  tags: tags
  sku: {
    name: 'Standard'
  }
  properties: {
    frontendIPConfigurations: [
      {
        name: 'frontend'
        properties: {
          privateIPAddress: loadBalancerIp
          privateIPAllocationMethod: 'Static'
          subnet: {
            id: '${vnet.id}/subnets/${privateLinkSubnetName}'
          }
        }
      }
    ]
    backendAddressPools: [
      // Lab: one backend (the gateway VM, which is also the forwarder), so the load balancer gives no redundancy.
      // Production: two or more forwarder VMs in different zones (docs/networking.md).
      {
        name: 'gateway'
      }
    ]
    probes: [for service in privateServices: {
      name: 'tcp-${service.name}'
      properties: {
        protocol: 'Tcp'
        port: service.port
        intervalInSeconds: 15
        numberOfProbes: 2
      }
    }]
    loadBalancingRules: [for service in privateServices: {
      name: service.name
      properties: {
        protocol: 'Tcp'
        frontendPort: service.port
        backendPort: service.port
        frontendIPConfiguration: {
          id: resourceId('Microsoft.Network/loadBalancers/frontendIPConfigurations', loadBalancerName, 'frontend')
        }
        backendAddressPool: {
          id: resourceId('Microsoft.Network/loadBalancers/backendAddressPools', loadBalancerName, 'gateway')
        }
        probe: {
          id: resourceId('Microsoft.Network/loadBalancers/probes', loadBalancerName, 'tcp-${service.name}')
        }
        enableFloatingIP: false
        // Measured: a Private Link Service closed an idle connection at 282 seconds, long before this value applies,
        // so clients need TCP keepalives or short-lived pooled connections (docs/networking.md).
        idleTimeoutInMinutes: 15
      }
    }]
  }
}

resource privateLinkService 'Microsoft.Network/privateLinkServices@2024-05-01' = {
  name: 'inventory-private-link'
  location: location
  tags: tags
  properties: {
    enableProxyProtocol: false
    // Measured: Fabric sends requests from several subscriptions it owns, so visibility cannot be narrowed to one
    // known subscription; every request needs manual approval. Check the workspace ID at the start of each
    // connection name before approving (docs/networking.md).
    visibility: polarisEnabled ? { subscriptions: ['*'] } : null
    loadBalancerFrontendIpConfigurations: [
      {
        id: '${loadBalancer.id}/frontendIPConfigurations/frontend'
      }
    ]
    ipConfigurations: [
      // One NAT IP is enough for the lab. Each NAT IP adds source ports for consumer connections; a Private Link
      // Service supports up to eight.
      {
        name: 'private-link-nat'
        properties: {
          primary: true
          privateIPAddress: privateLinkNatIp
          privateIPAddressVersion: 'IPv4'
          privateIPAllocationMethod: 'Static'
          subnet: {
            id: '${vnet.id}/subnets/${privateLinkSubnetName}'
          }
        }
      }
    ]
  }
}

resource gatewayNic 'Microsoft.Network/networkInterfaces@2024-05-01' = {
  name: 'inventory-gateway-nic'
  location: location
  tags: tags
  properties: {
    networkSecurityGroup: {
      id: gatewayNsg.id
    }
    ipConfigurations: [
      {
        name: 'primary'
        properties: {
          privateIPAddress: gatewayIp
          privateIPAllocationMethod: 'Static'
          subnet: {
            id: '${vnet.id}/subnets/${computeSubnetName}'
          }
          loadBalancerBackendAddressPools: [
            {
              id: '${loadBalancer.id}/backendAddressPools/gateway'
            }
          ]
        }
      }
    ]
  }
}

resource minioNic 'Microsoft.Network/networkInterfaces@2024-05-01' = {
  name: 'inventory-minio-nic'
  location: location
  tags: tags
  properties: {
    networkSecurityGroup: {
      id: minioNsg.id
    }
    ipConfigurations: [
      {
        name: 'primary'
        properties: {
          privateIPAddress: minioIp
          privateIPAllocationMethod: 'Static'
          subnet: {
            id: '${vnet.id}/subnets/${computeSubnetName}'
          }
        }
      }
    ]
  }
}

resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: vaultName
  location: location
  tags: tags
  properties: {
    createMode: 'default'
    tenantId: subscription().tenantId
    sku: {
      family: 'A'
      name: 'standard'
    }
    enableRbacAuthorization: true
    enableSoftDelete: true
    softDeleteRetentionInDays: 7
    publicNetworkAccess: 'Disabled'
    networkAcls: {
      bypass: 'None'
      defaultAction: 'Deny'
    }
  }
}

resource vaultPrivateEndpoint 'Microsoft.Network/privateEndpoints@2024-05-01' = {
  name: 'inventory-vault-private-endpoint'
  location: location
  tags: tags
  // Reserve the VMs' static addresses before Azure allocates the endpoint's address.
  dependsOn: [
    gatewayNic
    minioNic
  ]
  properties: {
    subnet: {
      id: '${vnet.id}/subnets/${computeSubnetName}'
    }
    privateLinkServiceConnections: [
      {
        name: 'inventory-vault-connection'
        properties: {
          privateLinkServiceId: keyVault.id
          groupIds: [
            'vault'
          ]
        }
      }
    ]
  }
}

resource vaultPrivateDns 'Microsoft.Network/privateDnsZones@2024-06-01' = {
  name: 'privatelink.vaultcore.azure.net'
  location: 'global'
  tags: tags
}

resource vaultDnsVnetLink 'Microsoft.Network/privateDnsZones/virtualNetworkLinks@2024-06-01' = {
  parent: vaultPrivateDns
  name: 'inventory-vnet'
  location: 'global'
  tags: tags
  properties: {
    registrationEnabled: false
    virtualNetwork: {
      id: vnet.id
    }
  }
}

resource vaultDnsZoneGroup 'Microsoft.Network/privateEndpoints/privateDnsZoneGroups@2024-05-01' = {
  parent: vaultPrivateEndpoint
  name: 'default'
  properties: {
    privateDnsZoneConfigs: [
      {
        name: 'vault'
        properties: {
          privateDnsZoneId: vaultPrivateDns.id
        }
      }
    ]
  }
}

resource gatewayVm 'Microsoft.Compute/virtualMachines@2024-03-01' = {
  name: 'inventory-gw'
  location: location
  tags: tags
  properties: {
    hardwareProfile: {
      vmSize: gatewayVmSize
    }
    osProfile: {
      computerName: 'inventory-gw'
      adminUsername: gatewayAdminUsername
      adminPassword: gatewayAdminPassword
    }
    storageProfile: {
      imageReference: {
        publisher: 'MicrosoftWindowsServer'
        offer: 'WindowsServer'
        sku: '2022-datacenter-azure-edition'
        version: 'latest'
      }
      osDisk: {
        name: 'inventory-gateway-os'
        createOption: 'FromImage'
        managedDisk: {
          storageAccountType: 'StandardSSD_LRS'
        }
      }
    }
    networkProfile: {
      networkInterfaces: [
        {
          id: gatewayNic.id
        }
      ]
    }
  }
}

var rustfsStartScript = replace(loadTextContent('rustfs_start.py'), '\n', '\n      ')
var polarisStartScript = replace(loadTextContent('polaris_start.py'), '\n', '\n      ')
var polarisCompose = replace(loadTextContent('polaris-compose.json'), '\n', '\n      ')
var rustfsCloudInit = replace(
  replace(
    replace(
      replace(
        replace(
          replace(
            replace(loadTextContent('rustfs-cloud-init.yaml'), '__RUSTFS_START_SCRIPT__', rustfsStartScript),
            '__POLARIS_START_SCRIPT__',
            polarisStartScript
          ),
          '__POLARIS_COMPOSE__',
          polarisCompose
        ),
        '__POLARIS_FQDN__',
        polarisFqdn
      ),
      '__S3_FQDN__',
      s3Fqdn
    ),
    '__STORAGE_IP__',
    minioIp
  ),
  '__VAULT_URI__',
  keyVault.properties.vaultUri
)
resource minioVm 'Microsoft.Compute/virtualMachines@2024-03-01' = {
  name: 'inventory-minio'
  location: location
  tags: tags
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    hardwareProfile: {
      vmSize: minioVmSize
    }
    osProfile: {
      computerName: 'inventory-minio'
      adminUsername: minioAdminUsername
      customData: base64(rustfsCloudInit)
      linuxConfiguration: {
        disablePasswordAuthentication: true
        ssh: {
          publicKeys: [
            {
              path: '/home/${minioAdminUsername}/.ssh/authorized_keys'
              keyData: minioSshPublicKey
            }
          ]
        }
      }
    }
    storageProfile: {
      imageReference: {
        publisher: 'Canonical'
        offer: 'ubuntu-24_04-lts'
        sku: 'server'
        version: 'latest'
      }
      osDisk: {
        name: 'inventory-minio-os'
        createOption: 'FromImage'
        managedDisk: {
          storageAccountType: 'StandardSSD_LRS'
        }
      }
    }
    networkProfile: {
      networkInterfaces: [
        {
          id: minioNic.id
        }
      ]
    }
  }
}

resource operatorVaultAccess 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(keyVault.id, operatorObjectId, vaultSecretsOfficerRole)
  scope: keyVault
  properties: {
    roleDefinitionId: vaultSecretsOfficerRole
    principalId: operatorObjectId
    principalType: 'User'
  }
}

resource minioVaultAccess 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(keyVault.id, minioVm.id, vaultSecretsUserRole)
  scope: keyVault
  properties: {
    roleDefinitionId: vaultSecretsUserRole
    principalId: minioVm.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource privateDns 'Microsoft.Network/privateDnsZones@2024-06-01' = {
  name: s3Fqdn
  location: 'global'
  tags: tags
}

resource dnsVnetLink 'Microsoft.Network/privateDnsZones/virtualNetworkLinks@2024-06-01' = {
  parent: privateDns
  name: 'inventory-vnet'
  location: 'global'
  tags: tags
  properties: {
    registrationEnabled: false
    virtualNetwork: {
      id: vnet.id
    }
  }
}

resource minioDnsRecord 'Microsoft.Network/privateDnsZones/A@2024-06-01' = {
  parent: privateDns
  name: '@'
  properties: {
    ttl: 60
    aRecords: [
      {
        ipv4Address: minioIp
      }
    ]
  }
}

resource polarisDns 'Microsoft.Network/privateDnsZones@2024-06-01' = if (polarisEnabled) {
  name: polarisEnabled ? polarisFqdn : 'polaris.invalid'
  location: 'global'
  tags: tags
}

resource polarisDnsVnetLink 'Microsoft.Network/privateDnsZones/virtualNetworkLinks@2024-06-01' = if (polarisEnabled) {
  parent: polarisDns
  name: 'inventory-vnet'
  location: 'global'
  tags: tags
  properties: {
    registrationEnabled: false
    virtualNetwork: {
      id: vnet.id
    }
  }
}

resource polarisDnsRecord 'Microsoft.Network/privateDnsZones/A@2024-06-01' = if (polarisEnabled) {
  parent: polarisDns
  name: '@'
  properties: {
    ttl: 60
    aRecords: [
      {
        ipv4Address: minioIp
      }
    ]
  }
}

output privateLinkServiceId string = privateLinkService.id
output keyVaultName string = keyVault.name
output gatewayVmName string = gatewayVm.name
output minioVmName string = minioVm.name
output minioPrivateIp string = minioIp
output s3Hostname string = s3Fqdn
// VNet-internal only: Fabric cannot reach this URI until the managed private endpoint route is proven.
output polarisHostname string = polarisFqdn
output polarisCatalogUri string = polarisEnabled ? 'https://${polarisFqdn}:${polarisPort}/api/catalog' : ''
