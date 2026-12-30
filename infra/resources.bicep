param environmentName string
param location string
param tags object
param resourceToken string

@secure()
param lastfmApiKey string
param spotifyClientId string
@secure()
param spotifyClientSecret string
param spotifyRedirectUri string
@secure()
param spotifyTokenEncryptionKey string
param customDomainName string

// Keep the original naming formula. Never redeploy the account, database or legacy containers.
var normalizedEnvironmentName = toLower(replace(replace(environmentName, '_', '-'), ' ', '-'))
resource cosmosAccount 'Microsoft.DocumentDB/databaseAccounts@2024-11-15' existing = {
  name: take('cosmos-${normalizedEnvironmentName}-${take(resourceToken, 6)}', 50)
}

resource cosmosDatabase 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases@2024-11-15' existing = {
  parent: cosmosAccount
  name: 'lastfm-timetraveler'
}

resource jobs 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases/containers@2024-11-15' = {
  parent: cosmosDatabase
  name: 'jobs'
  properties: {
    resource: {
      id: 'jobs'
      partitionKey: {
        paths: [
          '/id'
        ]
        kind: 'Hash'
        version: 2
      }
      defaultTtl: -1
    }
  }
}

resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: 'stmtt${resourceToken}'
  location: location
  tags: tags
  kind: 'StorageV2'
  sku: {
    name: 'Standard_LRS'
  }
  properties: {
    supportsHttpsTrafficOnly: true
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false
    defaultToOAuthAuthentication: true
  }
}

var functionName = 'func-mtt-${resourceToken}'
var candidateOrigin = 'https://${app.properties.defaultHostName}'
var allowCustomOrigin = !empty(customDomainName) && !contains(customDomainName, '*') && !contains(customDomainName, ',')

resource uploadCors 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
  properties: {
    cors: {
      corsRules: [
        {
          allowedOrigins: allowCustomOrigin ? [candidateOrigin, 'https://${customDomainName}'] : [candidateOrigin]
          allowedMethods: [
            'PUT'
          ]
          allowedHeaders: [
            'x-ms-blob-type'
            'x-ms-version'
            'Content-Type'
            'If-None-Match'
          ]
          exposedHeaders: [
            'ETag'
          ]
          maxAgeInSeconds: 600
        }
      ]
    }
  }
}

var blobOwner = 'b7e6dc6d-f1e8-4753-8033-0f276bb0955b'
var blobContributor = 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
var blobDelegator = 'db58b8e5-c6ad-4a2a-8342-4190687cbf4a'
var queueContributor = '974c5e8b-45b9-4653-ba55-5f855dd0fb88'
var deploymentContainer = 'deployment'
var containers = [
  { name: deploymentContainer, role: blobContributor }
  { name: 'staging', role: blobContributor }
  { name: 'azure-webjobs-hosts', role: blobOwner }
  { name: 'azure-webjobs-secrets', role: blobOwner }
]

// Containers must precede the app, but CORS on the default service needs the app's assigned hostname.
resource blobs 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = [for container in containers: {
  name: '${storage.name}/default/${container.name}'
  properties: {
    publicAccess: 'None'
  }
}]

resource lifecycle 'Microsoft.Storage/storageAccounts/managementPolicies@2023-05-01' = {
  parent: storage
  name: 'default'
  properties: {
    policy: {
      rules: [
        {
          name: 'expire-staged-uploads'
          enabled: true
          type: 'Lifecycle'
          definition: {
            filters: {
              blobTypes: [
                'blockBlob'
              ]
              prefixMatch: [
                'staging/'
              ]
            }
            actions: {
              baseBlob: {
                delete: {
                  daysAfterModificationGreaterThan: 1
                }
              }
            }
          }
        }
      ]
    }
  }
}

resource queueService 'Microsoft.Storage/storageAccounts/queueServices@2023-05-01' existing = {
  parent: storage
  name: 'default'
}

var queueNames = [
  'lookups'
  'imports'
  'lookups-poison'
  'imports-poison'
]

resource queues 'Microsoft.Storage/storageAccounts/queueServices/queues@2023-05-01' = [for queue in queueNames: {
  parent: queueService
  name: queue
  properties: {}
}]

resource plan 'Microsoft.Web/serverfarms@2024-11-01' = {
  name: 'plan-mtt-${resourceToken}'
  location: location
  tags: tags
  kind: 'functionapp'
  sku: {
    name: 'FC1'
    tier: 'FlexConsumption'
  }
  properties: {
    reserved: true
  }
}

resource app 'Microsoft.Web/sites@2024-11-01' = {
  name: functionName
  location: location
  tags: union(tags, { 'azd-service-name': 'functions' })
  kind: 'functionapp,linux'
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    serverFarmId: plan.id
    httpsOnly: true
    functionAppConfig: {
      runtime: {
        name: 'python'
        version: '3.13'
      }
      deployment: {
        storage: {
          type: 'blobContainer'
          value: '${storage.properties.primaryEndpoints.blob}${deploymentContainer}'
          authentication: {
            type: 'SystemAssignedIdentity'
          }
        }
      }
      scaleAndConcurrency: {
        alwaysReady: []
        maximumInstanceCount: 40
        instanceMemoryMB: 2048
        triggers: {
          http: {
            perInstanceConcurrency: 4
          }
        }
      }
    }
    siteConfig: {
      minTlsVersion: '1.2'
      ftpsState: 'Disabled'
      appSettings: [
        { name: 'AzureWebJobsStorage__accountName', value: storage.name }
        { name: 'AzureWebJobsStorage__credential', value: 'managedidentity' }
        { name: 'REQUIRE_COSMOS', value: '1' }
        { name: 'COSMOS_CONNECTION_STRING', value: cosmosAccount.listConnectionStrings().connectionStrings[0].connectionString }
        { name: 'COSMOS_DATABASE_NAME', value: cosmosDatabase.name }
        { name: 'COSMOS_CONTAINER_NAME', value: 'searches' }
        { name: 'LASTFM_API_KEY', value: lastfmApiKey }
        { name: 'SPOTIFY_CLIENT_ID', value: spotifyClientId }
        { name: 'SPOTIFY_CLIENT_SECRET', value: spotifyClientSecret }
        { name: 'SPOTIFY_REDIRECT_URI', value: spotifyRedirectUri }
        { name: 'SPOTIFY_TOKEN_ENCRYPTION_KEY', value: spotifyTokenEncryptionKey }
      ]
    }
  }
  dependsOn: [
    blobs
    queues
    jobs
  ]
}

// Only delegation-key generation needs account scope; restrict data access to named resources.
resource delegation 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, app.id, blobDelegator)
  properties: {
    principalId: app.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', blobDelegator)
  }
}

resource blobAccess 'Microsoft.Authorization/roleAssignments@2022-04-01' = [for (container, i) in containers: {
  scope: blobs[i]
  name: guid(blobs[i].id, app.id, container.role)
  properties: {
    principalId: app.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', container.role)
  }
}]

resource queueAccess 'Microsoft.Authorization/roleAssignments@2022-04-01' = [for (queue, i) in queueNames: {
  scope: queues[i]
  name: guid(queues[i].id, app.id, queueContributor)
  properties: {
    principalId: app.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', queueContributor)
  }
}]

output AZURE_FUNCTIONAPP_NAME string = app.name
output SERVICE_FUNCTIONS_URI string = candidateOrigin
output AZURE_COSMOS_DB_ACCOUNT_NAME string = cosmosAccount.name
output AZURE_COSMOS_DB_ENDPOINT string = cosmosAccount.properties.documentEndpoint
