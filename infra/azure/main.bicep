// Azure resources for the Real-Time IoT Sensor Data Pipeline.
//
// Event Hubs (Kafka endpoint) -> Azure Databricks -> ADLS Gen2 (Delta Lake)
// -> Synapse serverless SQL, with Key Vault, Log Analytics, alerts and a budget.
//
// Deploy with scripts/azure/deploy-azure.ps1 (it fills in every parameter).

targetScope = 'resourceGroup'

@description('Azure region for all resources.')
param location string = resourceGroup().location

@description('Short lowercase prefix used in resource names.')
@minLength(3)
@maxLength(10)
param prefix string = 'iotrail'

@description('Object ID of the person deploying (gets data and secret access).')
param deployerObjectId string

@description('Object ID of the AzureDatabricks enterprise application in this tenant (app ID 2ff814a6-3304-4ab8-85cb-cd0e6f879c1d). Lets the Key Vault-backed secret scope read secrets. Empty: the deploy script assigns the role after the workspace exists.')
param databricksAppObjectId string = ''

@description('Public IP address of your own computer: only it can open Airflow, Superset and SSH on the VM.')
param clientIpAddress string

@description('true: Azure Databricks runs Spark. false: Spark runs on the VM (for subscriptions where Databricks or its VM sizes are not available).')
param deployDatabricks bool = false

@description('Admin user name of the Airflow/Superset VM.')
param vmAdminUsername string = 'azureuser'

@description('SSH public key for the VM admin user.')
param vmSshPublicKey string

@description('VM size. Without Databricks it also runs Spark: 4 vCPU / 16 GB.')
param vmSize string = 'Standard_B4s_v2'

@description('Git repository cloned on the VM.')
param repoUrl string = 'https://github.com/abdalrahmanjamil/real-time-iot-sensor-data-pipeline.git'

@description('Git branch cloned on the VM.')
param repoBranch string = 'main'

@description('Daily automatic VM shutdown (not offered in every region).')
param enableAutoShutdown bool = true

@description('Daily automatic VM shutdown time (HHmm) to save credit.')
param vmAutoShutdownTime string = '2300'

@description('Windows time zone ID for the shutdown time.')
param vmAutoShutdownTimeZone string = 'Egypt Standard Time'

@description('Region for the Synapse workspace (some subscriptions allow Synapse only in certain regions). It reads the lake in the main region.')
param synapseLocation string = location

@description('Synapse SQL administrator login.')
param synapseSqlAdminLogin string = 'sqladminuser'

@secure()
@description('Synapse SQL administrator password.')
param synapseSqlAdminPassword string

@description('Event Hubs throughput units (Standard tier, 1 TU = 1 MB/s or 1000 events/s ingress).')
@minValue(1)
@maxValue(20)
param eventHubsCapacity int = 1

@description('Upper limit for Event Hubs auto-inflate.')
@minValue(1)
@maxValue(20)
param eventHubsMaxCapacity int = 4

@description('Partitions of the sensor.raw event hub.')
param eventHubPartitions int = 4

@description('Monthly budget for the resource group, in the subscription billing currency.')
param budgetAmount int = 50

@description('E-mail for budget and monitoring alerts.')
param alertEmail string

@description('First day of the budget period (yyyy-MM-01).')
param budgetStartDate string = utcNow('yyyy-MM-01')

var suffix = take(uniqueString(resourceGroup().id), 6)
var storageName = take('${prefix}lake${suffix}', 24)
var eventHubsName = '${prefix}-ehns-${suffix}'
var keyVaultName = take('${prefix}-kv-${suffix}', 24)
var databricksName = '${prefix}-dbw-${suffix}'
var synapseName = '${prefix}-syn-${suffix}'
var logAnalyticsName = '${prefix}-log-${suffix}'
var vmName = '${prefix}-vm-${suffix}'
var topicName = 'sensor.raw'
var tags = {
  project: 'real-time-iot-sensor-data-pipeline'
  workload: 'railway-track-monitoring'
}

// Built-in role definition IDs
var roleStorageBlobDataContributor = 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
var roleStorageBlobDataReader = '2a2b9908-6ea1-4ae2-8e65-a410df84e7d1'
var roleKeyVaultSecretsOfficer = 'b86a8fe4-44ce-4948-aee5-eccb2c155cd7'
var roleKeyVaultSecretsUser = '4633458b-17de-408a-b874-0445c86b69e6'
var cloudInit = replace(
  replace(
    replace(loadTextContent('vm/cloud-init.yaml'), '__REPO_URL__', repoUrl),
    '__REPO_BRANCH__',
    repoBranch
  ),
  '__ADMIN_USER__',
  vmAdminUsername
)

// ---------------------------------------------------------------------------
// Monitoring
// ---------------------------------------------------------------------------
resource logAnalytics 'Microsoft.OperationalInsights/workspaces@2023-09-01' = {
  name: logAnalyticsName
  location: location
  tags: tags
  properties: {
    sku: { name: 'PerGB2018' }
    retentionInDays: 30
  }
}

resource actionGroup 'Microsoft.Insights/actionGroups@2023-01-01' = {
  name: '${prefix}-alerts'
  location: 'global'
  tags: tags
  properties: {
    groupShortName: 'iotalerts'
    enabled: true
    emailReceivers: [
      {
        name: 'owner'
        emailAddress: alertEmail
        useCommonAlertSchema: true
      }
    ]
  }
}

// ---------------------------------------------------------------------------
// ADLS Gen2 (Delta Lake storage)
// ---------------------------------------------------------------------------
resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageName
  location: location
  tags: tags
  kind: 'StorageV2'
  sku: { name: 'Standard_LRS' }
  properties: {
    isHnsEnabled: true
    accessTier: 'Hot'
    minimumTlsVersion: 'TLS1_2'
    supportsHttpsTrafficOnly: true
    allowBlobPublicAccess: false
  }
}

resource blobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
}

resource lakeContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  parent: blobService
  name: 'lake'
}

resource synapseContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  parent: blobService
  name: 'synapse'
}

// ---------------------------------------------------------------------------
// Event Hubs (Kafka-compatible endpoint, port 9093, SASL_SSL)
// ---------------------------------------------------------------------------
resource eventHubs 'Microsoft.EventHub/namespaces@2024-01-01' = {
  name: eventHubsName
  location: location
  tags: tags
  sku: {
    name: 'Standard'
    tier: 'Standard'
    capacity: eventHubsCapacity
  }
  properties: {
    isAutoInflateEnabled: true
    maximumThroughputUnits: eventHubsMaxCapacity
    minimumTlsVersion: '1.2'
  }
}

resource sensorTopic 'Microsoft.EventHub/namespaces/eventhubs@2024-01-01' = {
  parent: eventHubs
  name: topicName
  properties: {
    partitionCount: eventHubPartitions
    messageRetentionInDays: 1
  }
}

resource sparkConsumerGroup 'Microsoft.EventHub/namespaces/eventhubs/consumergroups@2024-01-01' = {
  parent: sensorTopic
  name: 'spark-lakehouse'
}

// Least privilege: the producer can only send, Spark can only listen.
resource producerSendRule 'Microsoft.EventHub/namespaces/authorizationRules@2024-01-01' = {
  parent: eventHubs
  name: 'producer-send'
  properties: { rights: [ 'Send' ] }
}

resource sparkListenRule 'Microsoft.EventHub/namespaces/authorizationRules@2024-01-01' = {
  parent: eventHubs
  name: 'spark-listen'
  properties: { rights: [ 'Listen' ] }
}

// ---------------------------------------------------------------------------
// Key Vault (secrets for producer, Databricks and storage)
// ---------------------------------------------------------------------------
resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: keyVaultName
  location: location
  tags: tags
  properties: {
    tenantId: subscription().tenantId
    sku: { family: 'A', name: 'standard' }
    enableRbacAuthorization: true
    enableSoftDelete: true
    softDeleteRetentionInDays: 7
    publicNetworkAccess: 'Enabled'
  }
}

resource secretSend 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: keyVault
  name: 'eventhub-send-connection-string'
  properties: { value: producerSendRule.listKeys().primaryConnectionString }
}

resource secretListen 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: keyVault
  name: 'eventhub-listen-connection-string'
  properties: { value: sparkListenRule.listKeys().primaryConnectionString }
}

resource secretStorageKey 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: keyVault
  name: 'storage-account-key'
  properties: { value: storage.listKeys().keys[0].value }
}

resource deployerSecretsOfficer 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: keyVault
  name: guid(keyVault.id, deployerObjectId, roleKeyVaultSecretsOfficer)
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleKeyVaultSecretsOfficer)
    principalId: deployerObjectId
  }
}

resource databricksSecretsUser 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (!empty(databricksAppObjectId)) {
  scope: keyVault
  name: guid(keyVault.id, databricksAppObjectId, roleKeyVaultSecretsUser)
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleKeyVaultSecretsUser)
    principalId: databricksAppObjectId
    principalType: 'ServicePrincipal'
  }
}

resource deployerStorageContributor 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, deployerObjectId, roleStorageBlobDataContributor)
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataContributor)
    principalId: deployerObjectId
  }
}

// ---------------------------------------------------------------------------
// Azure Databricks (Premium: needed for secret scopes ACLs and diagnostics)
// ---------------------------------------------------------------------------
resource databricks 'Microsoft.Databricks/workspaces@2024-05-01' = if (deployDatabricks) {
  name: databricksName
  location: location
  tags: tags
  sku: { name: 'premium' }
  properties: {
    managedResourceGroupId: subscriptionResourceId(
      'Microsoft.Resources/resourceGroups',
      '${resourceGroup().name}-dbw-managed'
    )
  }
}

// ---------------------------------------------------------------------------
// Synapse workspace (serverless SQL only: pay per TB scanned, no dedicated pool)
// ---------------------------------------------------------------------------
resource synapse 'Microsoft.Synapse/workspaces@2021-06-01' = {
  name: synapseName
  location: synapseLocation
  tags: tags
  identity: { type: 'SystemAssigned' }
  properties: {
    defaultDataLakeStorage: {
      accountUrl: storage.properties.primaryEndpoints.dfs
      filesystem: synapseContainer.name
    }
    sqlAdministratorLogin: synapseSqlAdminLogin
    sqlAdministratorLoginPassword: synapseSqlAdminPassword
    managedResourceGroupName: '${resourceGroup().name}-syn-managed'
  }
}

resource synapseFirewallAzure 'Microsoft.Synapse/workspaces/firewallRules@2021-06-01' = {
  parent: synapse
  name: 'AllowAllWindowsAzureIps'
  properties: {
    startIpAddress: '0.0.0.0'
    endIpAddress: '0.0.0.0'
  }
}

resource synapseFirewallClient 'Microsoft.Synapse/workspaces/firewallRules@2021-06-01' = {
  parent: synapse
  name: 'AllowDeployerClient'
  properties: {
    startIpAddress: clientIpAddress
    endIpAddress: clientIpAddress
  }
}

resource synapseFirewallVm 'Microsoft.Synapse/workspaces/firewallRules@2021-06-01' = {
  parent: synapse
  name: 'AllowAirflowSupersetVm'
  properties: {
    startIpAddress: vmPublicIp.properties.ipAddress
    endIpAddress: vmPublicIp.properties.ipAddress
  }
}

// Synapse reads the Delta tables with its managed identity.
resource synapseStorageReader 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, synapse.id, roleStorageBlobDataReader)
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataReader)
    principalId: synapse.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

// ---------------------------------------------------------------------------
// VM for the self-hosted tools: Airflow + Superset + PostgreSQL (Docker)
// ---------------------------------------------------------------------------
resource vmNsg 'Microsoft.Network/networkSecurityGroups@2024-01-01' = {
  name: '${vmName}-nsg'
  location: location
  tags: tags
  properties: {
    securityRules: [
      {
        name: 'allow-owner-ssh-airflow-superset'
        properties: {
          priority: 100
          direction: 'Inbound'
          access: 'Allow'
          protocol: 'Tcp'
          sourceAddressPrefix: clientIpAddress
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRanges: [ '22', '8080', '8088' ]
        }
      }
    ]
  }
}

resource vnet 'Microsoft.Network/virtualNetworks@2024-01-01' = {
  name: '${prefix}-vnet-${suffix}'
  location: location
  tags: tags
  properties: {
    addressSpace: { addressPrefixes: [ '10.20.0.0/16' ] }
    subnets: [
      {
        name: 'tools'
        properties: {
          addressPrefix: '10.20.1.0/24'
          networkSecurityGroup: { id: vmNsg.id }
        }
      }
    ]
  }
}

resource vmPublicIp 'Microsoft.Network/publicIPAddresses@2024-01-01' = {
  name: '${vmName}-ip'
  location: location
  tags: tags
  sku: { name: 'Standard' }
  properties: {
    publicIPAllocationMethod: 'Static'
    dnsSettings: { domainNameLabel: '${prefix}-${suffix}' }
  }
}

resource vmNic 'Microsoft.Network/networkInterfaces@2024-01-01' = {
  name: '${vmName}-nic'
  location: location
  tags: tags
  properties: {
    ipConfigurations: [
      {
        name: 'ipconfig1'
        properties: {
          subnet: { id: vnet.properties.subnets[0].id }
          privateIPAllocationMethod: 'Dynamic'
          publicIPAddress: { id: vmPublicIp.id }
        }
      }
    ]
  }
}

resource vm 'Microsoft.Compute/virtualMachines@2024-07-01' = {
  name: vmName
  location: location
  tags: tags
  identity: { type: 'SystemAssigned' }
  properties: {
    hardwareProfile: { vmSize: vmSize }
    osProfile: {
      computerName: 'iot-tools'
      adminUsername: vmAdminUsername
      customData: base64(cloudInit)
      linuxConfiguration: {
        disablePasswordAuthentication: true
        ssh: {
          publicKeys: [
            {
              path: '/home/${vmAdminUsername}/.ssh/authorized_keys'
              keyData: vmSshPublicKey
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
        createOption: 'FromImage'
        diskSizeGB: 64
        managedDisk: { storageAccountType: 'StandardSSD_LRS' }
      }
    }
    networkProfile: {
      networkInterfaces: [ { id: vmNic.id } ]
    }
  }
}

resource vmAutoShutdown 'Microsoft.DevTestLab/schedules@2018-09-15' = if (enableAutoShutdown) {
  name: 'shutdown-computevm-${vmName}'
  location: location
  tags: tags
  properties: {
    status: 'Enabled'
    taskType: 'ComputeVmShutdownTask'
    dailyRecurrence: { time: vmAutoShutdownTime }
    timeZoneId: vmAutoShutdownTimeZone
    targetResourceId: vm.id
    notificationSettings: { status: 'Disabled' }
  }
}

// The VM reads its secrets (Event Hubs, Databricks token, passwords) from Key Vault.
resource vmSecretsUser 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: keyVault
  name: guid(keyVault.id, vm.id, roleKeyVaultSecretsUser)
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleKeyVaultSecretsUser)
    principalId: vm.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

// ---------------------------------------------------------------------------
// Diagnostics, alerts and budget
// ---------------------------------------------------------------------------
resource eventHubsDiagnostics 'Microsoft.Insights/diagnosticSettings@2021-05-01-preview' = {
  scope: eventHubs
  name: 'to-log-analytics'
  properties: {
    workspaceId: logAnalytics.id
    logs: [ { categoryGroup: 'allLogs', enabled: true } ]
    metrics: [ { category: 'AllMetrics', enabled: true } ]
  }
}

resource databricksDiagnostics 'Microsoft.Insights/diagnosticSettings@2021-05-01-preview' = if (deployDatabricks) {
  scope: databricks
  name: 'to-log-analytics'
  properties: {
    workspaceId: logAnalytics.id
    logs: [
      { category: 'jobs', enabled: true }
      { category: 'clusters', enabled: true }
    ]
  }
}

resource throttlingAlert 'Microsoft.Insights/metricAlerts@2018-03-01' = {
  name: '${prefix}-eventhubs-throttled'
  location: 'global'
  tags: tags
  properties: {
    description: 'Event Hubs is throttling the replay: raise throughput units or lower the replay speed.'
    severity: 2
    enabled: true
    scopes: [ eventHubs.id ]
    evaluationFrequency: 'PT5M'
    windowSize: 'PT5M'
    criteria: {
      'odata.type': 'Microsoft.Azure.Monitor.SingleResourceMultipleMetricCriteria'
      allOf: [
        {
          name: 'throttled'
          criterionType: 'StaticThresholdCriterion'
          metricName: 'ThrottledRequests'
          metricNamespace: 'Microsoft.EventHub/namespaces'
          operator: 'GreaterThan'
          threshold: 0
          timeAggregation: 'Total'
        }
      ]
    }
    actions: [ { actionGroupId: actionGroup.id } ]
  }
}

resource budget 'Microsoft.Consumption/budgets@2023-11-01' = {
  name: '${prefix}-monthly-budget'
  properties: {
    category: 'Cost'
    amount: budgetAmount
    timeGrain: 'Monthly'
    timePeriod: { startDate: budgetStartDate }
    notifications: {
      actual80: {
        enabled: true
        operator: 'GreaterThanOrEqualTo'
        threshold: 80
        thresholdType: 'Actual'
        contactEmails: [ alertEmail ]
      }
      forecast100: {
        enabled: true
        operator: 'GreaterThanOrEqualTo'
        threshold: 100
        thresholdType: 'Forecasted'
        contactEmails: [ alertEmail ]
      }
    }
  }
}

// ---------------------------------------------------------------------------
// Outputs used by the deploy script
// ---------------------------------------------------------------------------
output storageAccountName string = storage.name
output lakeRoot string = 'abfss://lake@${storage.name}.dfs.core.windows.net'
output eventHubsNamespace string = eventHubs.name
output eventHubsBootstrap string = '${eventHubs.name}.servicebus.windows.net:9093'
output keyVaultName string = keyVault.name
output keyVaultUri string = keyVault.properties.vaultUri
output keyVaultResourceId string = keyVault.id
output databricksWorkspaceUrl string = deployDatabricks ? 'https://${databricks!.properties.workspaceUrl}' : ''
output synapseWorkspaceName string = synapse.name
output synapseServerlessEndpoint string = '${synapse.name}-ondemand.sql.azuresynapse.net'
output logAnalyticsWorkspaceName string = logAnalytics.name
output vmName string = vm.name
output vmFqdn string = vmPublicIp.properties.dnsSettings.fqdn
output vmNsgName string = vmNsg.name
