targetScope = 'resourceGroup'

// Adds the private OpenMetadata VM to an existing dedicated lab. Nothing in main.bicep is modified: the VNet is
// referenced as an existing resource and the new VM has its own NIC and network security group.

@description('Lab identifier of the existing lab; copied to the tags so cleanup can find these resources.')
param labId string

@description('Azure region of the existing lab.')
param location string = resourceGroup().location

@description('Linux administrator name for the OpenMetadata VM.')
param adminUsername string

@description('OpenSSH public key used to reach the VM through Bastion.')
param sshPublicKey string

@description('Size of the OpenMetadata VM. The stack needs roughly 4 to 6 GB; 16 GB leaves headroom for ingestion.')
param vmSize string = 'Standard_D4s_v5'

@description('Static private address in the lab compute subnet. Must be unused and match the NSG rule you add on the storage VM.')
param omIp string = '10.76.1.7'

@description('OS disk size in GB. The images and databases of a demo-sized catalog stay well below the default.')
param osDiskSizeGb int = 64

var tags = {
  managedBy: 'fabric-private-s3-medallion-demo'
  labId: labId
  purpose: 'v2.4-openmetadata'
}
var computeSubnetName = 'compute'
var bastionSubnetPrefix = '10.76.0.0/26'

// Strip carriage returns so a Windows checkout renders the same cloud-init as a Linux one.
var omStartScript = replace(replace(loadTextContent('openmetadata_start.py'), '\r', ''), '\n', '\n      ')
var omCompose = replace(replace(loadTextContent('openmetadata-compose.yaml'), '\r', ''), '\n', '\n      ')
var omCloudInit = replace(
  replace(
    replace(loadTextContent('openmetadata-cloud-init.yaml'), '\r', ''),
    '__OPENMETADATA_START_SCRIPT__',
    omStartScript
  ),
  '__OPENMETADATA_COMPOSE__',
  omCompose
)

resource vnet 'Microsoft.Network/virtualNetworks@2024-05-01' existing = {
  name: 'inventory-vnet'
}

resource omNsg 'Microsoft.Network/networkSecurityGroups@2024-05-01' = {
  name: 'inventory-om-nsg'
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
          sourceAddressPrefix: bastionSubnetPrefix
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRange: '22'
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

resource omNic 'Microsoft.Network/networkInterfaces@2024-05-01' = {
  name: 'inventory-om-nic'
  location: location
  tags: tags
  properties: {
    networkSecurityGroup: {
      id: omNsg.id
    }
    ipConfigurations: [
      {
        name: 'primary'
        properties: {
          privateIPAddress: omIp
          privateIPAllocationMethod: 'Static'
          subnet: {
            id: '${vnet.id}/subnets/${computeSubnetName}'
          }
        }
      }
    ]
  }
}

resource omVm 'Microsoft.Compute/virtualMachines@2024-03-01' = {
  name: 'inventory-om'
  location: location
  tags: tags
  properties: {
    hardwareProfile: {
      vmSize: vmSize
    }
    osProfile: {
      computerName: 'inventory-om'
      adminUsername: adminUsername
      customData: base64(omCloudInit)
      linuxConfiguration: {
        disablePasswordAuthentication: true
        ssh: {
          publicKeys: [
            {
              path: '/home/${adminUsername}/.ssh/authorized_keys'
              keyData: sshPublicKey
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
        name: 'inventory-om-os'
        createOption: 'FromImage'
        diskSizeGB: osDiskSizeGb
        managedDisk: {
          storageAccountType: 'StandardSSD_LRS'
        }
      }
    }
    networkProfile: {
      networkInterfaces: [
        {
          id: omNic.id
        }
      ]
    }
  }
}

output vmName string = omVm.name
output privateIp string = omIp
