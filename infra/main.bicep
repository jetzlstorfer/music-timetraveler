targetScope = 'subscription'

@minLength(1)
@maxLength(64)
@description('Name of the environment that is used to generate a short unique hash for resources.')
param environmentName string

@minLength(1)
@description('Use the original environment location to preserve the Cosmos account name.')
param location string

@description('Last.fm API key.')
@secure()
param lastfmApiKey string = ''

@description('Spotify OAuth client id.')
param spotifyClientId string = ''

@description('Spotify OAuth client secret.')
@secure()
param spotifyClientSecret string = ''

@description('Spotify OAuth redirect URI (must match the Spotify app dashboard).')
param spotifyRedirectUri string = ''

@description('Fernet key (url-safe base64) used to encrypt Spotify refresh tokens.')
@secure()
param spotifyTokenEncryptionKey string = ''

@description('Optional approved hostname for direct browser uploads. Does not bind or move the domain.')
param customDomainName string = ''

var tags = { 'azd-env-name': environmentName }
var resourceToken = toLower(uniqueString(subscription().id, environmentName, location))

resource rg 'Microsoft.Resources/resourceGroups@2022-09-01' existing = {
  name: 'rg-${environmentName}'
}

module resources 'resources.bicep' = {
  name: 'functions-${resourceToken}'
  scope: rg
  params: {
    environmentName: environmentName
    location: location
    tags: tags
    resourceToken: resourceToken
    lastfmApiKey: lastfmApiKey
    spotifyClientId: spotifyClientId
    spotifyClientSecret: spotifyClientSecret
    spotifyRedirectUri: spotifyRedirectUri
    spotifyTokenEncryptionKey: spotifyTokenEncryptionKey
    customDomainName: customDomainName
  }
}

output AZURE_RESOURCE_GROUP string = rg.name
output AZURE_FUNCTIONAPP_NAME string = resources.outputs.AZURE_FUNCTIONAPP_NAME
output SERVICE_FUNCTIONS_URI string = resources.outputs.SERVICE_FUNCTIONS_URI
output AZURE_COSMOS_DB_ACCOUNT_NAME string = resources.outputs.AZURE_COSMOS_DB_ACCOUNT_NAME
output AZURE_COSMOS_DB_ENDPOINT string = resources.outputs.AZURE_COSMOS_DB_ENDPOINT
