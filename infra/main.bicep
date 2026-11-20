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

@description('Linux MinIO VM administrator name.')
param minioAdminUsername string

@description('OpenSSH public key used to access the Linux VM through Bastion.')
param minioSshPublicKey string

@description('Entra object ID of the operator who will manage lab secrets.')
param operatorObjectId string

@description('S3 hostname covered by the server certificate.')
param s3Fqdn string

@description('Size of the Windows gateway VM.')
param gatewayVmSize string = 'Standard_D4s_v5'

@description('Size of the Linux MinIO VM.')
param minioVmSize string = 'Standard_D2s_v5'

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
    securityRules: [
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
    ]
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
          destinationPortRanges: [
            '9000'
            '9001'
          ]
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
      {
        name: 'gateway'
      }
    ]
    probes: [
      {
        name: 'tcp-s3'
        properties: {
          protocol: 'Tcp'
          port: 9000
          intervalInSeconds: 15
          numberOfProbes: 2
        }
      }
    ]
    loadBalancingRules: [
      {
        name: 's3'
        properties: {
          protocol: 'Tcp'
          frontendPort: 9000
          backendPort: 9000
          frontendIPConfiguration: {
            id: resourceId('Microsoft.Network/loadBalancers/frontendIPConfigurations', loadBalancerName, 'frontend')
          }
          backendAddressPool: {
            id: resourceId('Microsoft.Network/loadBalancers/backendAddressPools', loadBalancerName, 'gateway')
          }
          probe: {
            id: resourceId('Microsoft.Network/loadBalancers/probes', loadBalancerName, 'tcp-s3')
          }
          enableFloatingIP: false
          idleTimeoutInMinutes: 15
        }
      }
    ]
  }
}

resource privateLinkService 'Microsoft.Network/privateLinkServices@2024-05-01' = {
  name: 'inventory-private-link'
  location: location
  tags: tags
  properties: {
    enableProxyProtocol: false
    loadBalancerFrontendIpConfigurations: [
      {
        id: '${loadBalancer.id}/frontendIPConfigurations/frontend'
      }
    ]
    ipConfigurations: [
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

var minioStartScript = replace(loadTextContent('minio_start.py'), '\n', '\n      ')
var minioCloudInit = replace(
  replace(loadTextContent('minio-cloud-init.yaml'), '__MINIO_START_SCRIPT__', minioStartScript),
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
      customData: base64(minioCloudInit)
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

output privateLinkServiceId string = privateLinkService.id
output keyVaultName string = keyVault.name
output gatewayVmName string = gatewayVm.name
output minioVmName string = minioVm.name
output minioPrivateIp string = minioIp
output s3Hostname string = s3Fqdn
