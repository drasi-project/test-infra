targetScope = 'resourceGroup'

param location string = resourceGroup().location

@minLength(4)
@maxLength(22)
param clusterName string
param databaseName string = 'drasi_perf'
param skuName string = 'Dev(No SLA)_Standard_E2a_v4'
param viewerGroupObjectId string = ''

type DatabaseAdmin = {
  principalId: string
  principalType: 'User' | 'Group'
}
param admins DatabaseAdmin[] = []

param githubRepo string = 'drasi-project/test-infra'
@description('Exact name of the protected environment used by the publisher workflow. Protect any alternate environment before provisioning.')
param githubEnvironment string = 'kusto'

@description('Exact, protected branch names (not refs or patterns) allowed to stage benchmark inputs.')
@maxLength(20)
param trustedStageBranches string[] = ['main']

@minLength(3)
@maxLength(24)
param stageAccountName string = 'perf${uniqueString(resourceGroup().id, clusterName)}'
param schemaUpdateTag string = utcNow()

var issuer = 'https://token.actions.githubusercontent.com'
var audiences = ['api://AzureADTokenExchange']
var blobReaderRoleId = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', '2a2b9908-6ea1-4ae2-8e65-a410df84e7d1')
var blobContributorRoleId = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'ba92f5b4-2d11-453d-a403-e96b0029c9fe')

resource cluster 'Microsoft.Kusto/clusters@2025-02-14' = {
  name: clusterName
  location: location
  sku: {
    name: skuName
    tier: 'Basic'
    capacity: 1
  }
  properties: {
    enableAutoStop: false
    publicNetworkAccess: 'Enabled'
  }
}

resource database 'Microsoft.Kusto/clusters/databases@2025-02-14' = {
  parent: cluster
  name: databaseName
  location: location
  kind: 'ReadWrite'
  properties: {
    hotCachePeriod: 'P365D'
  }
}

resource schema 'Microsoft.Kusto/clusters/databases/scripts@2025-02-14' = {
  parent: database
  name: 'perf-schema'
  properties: {
    // This is public, versioned DDL, not a credential or a deploy-time script parameter.
    #disable-next-line use-secure-value-for-secure-inputs
    scriptContent: loadTextContent('schema.kql')
    forceUpdateTag: schemaUpdateTag
    continueOnErrors: false
  }
}

resource publisher 'Microsoft.ManagedIdentity/userAssignedIdentities@2024-11-30' = {
  name: '${clusterName}-publisher'
  location: location
}

resource publisherCredential 'Microsoft.ManagedIdentity/userAssignedIdentities/federatedIdentityCredentials@2024-11-30' = {
  parent: publisher
  name: 'github-kusto'
  properties: {
    issuer: issuer
    audiences: audiences
    subject: 'repo:${githubRepo}:environment:${githubEnvironment}'
  }
}

resource publisherRoles 'Microsoft.Kusto/clusters/databases/principalAssignments@2025-02-14' = [for role in ['Ingestor', 'Viewer']: {
  parent: database
  name: 'publisher-${role}'
  properties: {
    role: role
    principalType: 'App'
    principalId: publisher.properties.clientId
    tenantId: tenant().tenantId
  }
}]

resource viewers 'Microsoft.Kusto/clusters/databases/principalAssignments@2025-02-14' = if (!empty(viewerGroupObjectId)) {
  parent: database
  name: 'team-viewers'
  properties: {
    role: 'Viewer'
    principalType: 'Group'
    principalId: viewerGroupObjectId
    tenantId: tenant().tenantId
  }
}

resource databaseAdmins 'Microsoft.Kusto/clusters/databases/principalAssignments@2025-02-14' = [for admin in admins: {
  parent: database
  name: 'admin-${guid(admin.principalType, admin.principalId)}'
  properties: {
    role: 'Admin'
    principalType: admin.principalType
    principalId: admin.principalId
    tenantId: tenant().tenantId
  }
}]

resource stageAccount 'Microsoft.Storage/storageAccounts@2025-06-01' = {
  name: stageAccountName
  location: location
  kind: 'StorageV2'
  sku: {
    name: 'Standard_LRS'
  }
  properties: {
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false
    defaultToOAuthAuthentication: true
    minimumTlsVersion: 'TLS1_2'
    supportsHttpsTrafficOnly: true
    publicNetworkAccess: 'Enabled'
  }
}

resource blobs 'Microsoft.Storage/storageAccounts/blobServices@2025-06-01' = {
  parent: stageAccount
  name: 'default'
  properties: {}
}

resource perfRuns 'Microsoft.Storage/storageAccounts/blobServices/containers@2025-06-01' = {
  parent: blobs
  name: 'perf-runs'
  properties: {
    publicAccess: 'None'
  }
}

resource stageExpiry 'Microsoft.Storage/storageAccounts/managementPolicies@2025-06-01' = {
  parent: stageAccount
  name: 'default'
  properties: {
    policy: {
      rules: [
        {
          name: 'expireStagedRuns'
          enabled: true
          type: 'Lifecycle'
          definition: {
            filters: {
              blobTypes: ['blockBlob']
              prefixMatch: ['${perfRuns.name}/runs/']
            }
            actions: {
              baseBlob: {
                delete: {
                  daysAfterModificationGreaterThan: 90
                }
              }
            }
          }
        }
      ]
    }
  }
}

resource stager 'Microsoft.ManagedIdentity/userAssignedIdentities@2024-11-30' = {
  name: '${clusterName}-stage'
  location: location
}

// TEMPORARY: kusto-test replaces all branch trust for the single-job smoke test.
var smokeTest = githubEnvironment == 'kusto-test'
resource smokeStageCredential 'Microsoft.ManagedIdentity/userAssignedIdentities/federatedIdentityCredentials@2024-11-30' = if (smokeTest) {
  parent: stager
  name: 'github-kusto-test'
  properties: {
    issuer: issuer
    audiences: audiences
    subject: 'repo:${githubRepo}:environment:kusto-test'
  }
}

// Entra does not support concurrent credential creation on the same identity.
@batchSize(1)
resource stageCredentials 'Microsoft.ManagedIdentity/userAssignedIdentities/federatedIdentityCredentials@2024-11-30' = [for branch in (smokeTest ? [] : trustedStageBranches): {
  parent: stager
  name: 'branch-${uniqueString(branch)}'
  properties: {
    issuer: issuer
    audiences: audiences
    subject: 'repo:${githubRepo}:ref:refs/heads/${branch}'
  }
}]

resource stageUpload 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: perfRuns
  name: guid(perfRuns.id, stager.id, blobContributorRoleId)
  properties: {
    roleDefinitionId: blobContributorRoleId
    principalId: stager.properties.principalId
    principalType: 'ServicePrincipal'
  }
}

resource publisherDownload 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: perfRuns
  name: guid(perfRuns.id, publisher.id, blobReaderRoleId)
  properties: {
    roleDefinitionId: blobReaderRoleId
    principalId: publisher.properties.principalId
    principalType: 'ServicePrincipal'
  }
}

output clusterUri string = cluster.properties.uri
output dataIngestionUri string = cluster.properties.dataIngestionUri
output databaseName string = database.name
output ciClientId string = publisher.properties.clientId
output tenantId string = tenant().tenantId
output stageAccountName string = stageAccount.name
output stageClientId string = stager.properties.clientId
