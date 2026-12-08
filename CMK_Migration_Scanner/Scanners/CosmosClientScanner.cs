// ------------------------------------------------------------
// Copyright (c) Microsoft Corporation.  All rights reserved.
// ------------------------------------------------------------

namespace CmkScanner
{
    using System.Collections.Concurrent;
    using System.Net;
    using Azure.Core;
    using Azure.Identity;
    using Microsoft.Azure.Cosmos;

    /// <summary>
    /// This record has the expected format of the response from the Query.
    /// The Query searchs for documents with an ID bigger than 990, and if 
    /// it finds at least one, returns true and stops searching. Otherwise,
    ///  returns false or no response at all.
    /// </summary>
    public record ExpectedResult(bool DocumentFound);

    /// <summary>
    /// This class corresponds to the scanner that will be used to check if the
    /// account has IDs with a length greater than 990 for all the accounts
    /// of the following API types: SQL, Gremlin and Table.
    /// This scanner uses Microsoft.Azure.Cosmos SDK to connect to the account
    /// via Account Keys (with hostname and key or connection string) or AAD.
    /// </summary>
    public class CosmosClientScanner
    {
        private const int MaxThrottlingRetries = 4;

        // Query stops once it finds a document with a big ID.
        public static readonly string Query =
            "SELECT TOP 1 c.id != 0 as DocumentFound FROM c WHERE LENGTH(c.id) > 990";

        /// <summary>
        /// Get all containers from the account using the CosmosClient.
        /// </summary>
        /// <param name="client">Current active cosmos client.</param>
        /// <returns>List of all containers of the Cosmos DB Account.</returns>
        /// <exception cref="Exception"></exception>
        public async static Task<List<DatabaseAndContainer>> GetAllContainersAsync(CosmosClient client)
        {
            // Setup async options. ConcurrentBag is thread safe.
            ConcurrentBag<DatabaseAndContainer> containers = [];
            CancellationTokenSource cancellationTokenSource = new();

            // Flag used as integer to be able to use Interlocked.Exchange between threads.
            int unexpectedError = 0;

            // Get all databases from the account.
            List<Database> databases = await GetDatabasesFromAccountAsync(client, cancellationTokenSource.Token);

            //Using Tasks as these are not heavy async operations, only get containers.
            List<Task> tasksToGetContainersPerDb = [];
            foreach (Database db in databases)
            {
                Task task = Task.Run(async () =>
                {
                    try
                    {
                        List<DatabaseAndContainer> containersFromDb =
                            await GetContainersFromDatabaseAsync(db, cancellationTokenSource.Token);

                        foreach (DatabaseAndContainer contAndDb in containersFromDb)
                        {
                            containers.Add(contAndDb);
                        }
                    }
                    catch (Exception e)
                    {
                        CmkScannerUtility.WriteScannerUpdate(
                            $"ERROR: Unexpected error when fetching containers from database {db.Id}. Exception: {e}",
                            ConsoleColor.Red);

                        // Set flag to 1 to let other tasks know an error happened.
                        Interlocked.Exchange(ref unexpectedError, 1);
                        cancellationTokenSource.Cancel();
                    }

                }, cancellationTokenSource.Token);

                // Add to task list to wait for all tasks to finish later on.
                tasksToGetContainersPerDb.Add(task);
            }

            // Wait for all tasks to finish.
            await Task.WhenAll(tasksToGetContainersPerDb);

            // If an unexpected error happened, throw exception. Else, return containers.
            return unexpectedError == 1
                ? throw new Exception(
                    "Unexpected error when fetching containers from account.")
                : containers.ToList();
        }

        /// <summary>
        /// Get all he databases from the account using the CosmosClient.
        /// </summary>
        /// <param name="client">Current active cosmos client.</param>
        /// <param name="cancellationToken">Cancellation token in case an unexpected 
        /// error happened or a big ID was already found.</param>
        /// <returns>List of all the databases in the Cosmos DB Account.</returns>
        public static async Task<List<Database>> GetDatabasesFromAccountAsync(
            CosmosClient client,
            CancellationToken cancellationToken)
        {
            List<Database> databases = [];
            using (FeedIterator<DatabaseProperties> iterator =
                client.GetDatabaseQueryIterator<DatabaseProperties>())
            {
                while (iterator.HasMoreResults)
                {
                    foreach (DatabaseProperties db in await iterator.ReadNextAsync(cancellationToken))
                    {
                        databases.Add(client.GetDatabase(db.Id));
                    }
                }
            }
            return databases;
        }

        /// <summary>
        /// Get all containers from the database using the CosmosClient.
        /// </summary>
        /// <param name="database">Current database to extract the container available.</param>
        /// <param name="cancellationToken">Cancellation token in case an unexpected 
        /// error happened or a big ID was already found.</param>
        /// <returns>List of all containers from the specific database passed from parameter.</returns>
        public async static Task<List<DatabaseAndContainer>> GetContainersFromDatabaseAsync(
            Database database,
            CancellationToken cancellationToken)
        {
            List<DatabaseAndContainer> containers = [];
            using (FeedIterator<ContainerProperties> iterator =
                database.GetContainerQueryIterator<ContainerProperties>())
            {
                while (iterator.HasMoreResults)
                {
                    foreach (ContainerProperties container in await iterator.ReadNextAsync(cancellationToken))
                    {
                        // Saves database and container names.
                        containers.Add(new DatabaseAndContainer(database.Id, container.Id));
                    }
                }
            }
            return containers;
        }

        /// <summary>
        /// Triggers the query to search for documents with big IDs in the container.
        /// Waits for the result and if a document with a big ID is found, it prints a message
        /// to let the customer know where it is located the document affected. It also throws 
        /// the cancellation token to stop the query as it is not needed to keep searching.
        /// </summary>
        /// <param name="client">Current active cosmos client.</param>
        /// <param name="query">Query to run in the container.</param>
        /// <param name="databaseName" >Database were the query is being excuted.</param>
        /// <param name="containerName">Container were the query is being excuted.</param>
        /// <param name="cancellationToken">Cancellation token in case an unexpected 
        /// error happened or a big ID was already found.</param>
        /// <returns>Boolean that indicates if a big id was found or not.</returns>
        public static async Task<bool> SearchForDocumentsWithBigIdsAsync(
            CosmosClient client,
            string query,
            string databaseName,
            string containerName,
            int exponentialBaseValue,
            CancellationToken cancellationToken)
        {
            // Get the container to run the query.
            Container container = client.GetContainer(databaseName, containerName);

            QueryRequestOptions queryRequestOptions = new()
            {
                MaxConcurrency = -1,
                MaxBufferedItemCount = -1,
                MaxItemCount = -1
            };

            string? continuationToken = null;
            int retryAttemptsForTooManyRequests = 0;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();

                try
                {
                    using FeedIterator<ExpectedResult> iterator = container.GetItemQueryIterator<ExpectedResult>(
                        queryText: query,
                        continuationToken: continuationToken,
                        requestOptions: queryRequestOptions);

                    while (iterator.HasMoreResults)
                    {
                        FeedResponse<ExpectedResult> currentResultSet =
                            await iterator.ReadNextAsync(cancellationToken);

                        foreach (ExpectedResult res in currentResultSet)
                        {
                            if (res.DocumentFound)
                            {
                                CmkScannerUtility.WriteScannerUpdate(
                                    $"In the container {container.Id}, there is at least one document with big id.",
                                    ConsoleColor.Red);
                                return true;
                            }
                        }

                        continuationToken = currentResultSet.ContinuationToken;
                    }

                    return false;
                }
                catch (CosmosException e) when (
                    e.StatusCode == HttpStatusCode.TooManyRequests
                    && retryAttemptsForTooManyRequests < CosmosClientScanner.MaxThrottlingRetries)
                {
                    retryAttemptsForTooManyRequests++;
                    TimeSpan delay = e.RetryAfter.GetValueOrDefault();
                    if (delay <= TimeSpan.Zero)
                    {
                        delay = TimeSpan.FromSeconds(
                            Math.Min(60, Math.Pow(exponentialBaseValue, retryAttemptsForTooManyRequests)));
                    }

                    CmkScannerUtility.WriteScannerUpdate(
                        $"Throttled scanning container {containerName} in database {databaseName}. Retrying from the last completed page in {delay}. Retry {retryAttemptsForTooManyRequests}/{CosmosClientScanner.MaxThrottlingRetries}.",
                        ConsoleColor.Yellow);
                    await Task.Delay(delay, cancellationToken);
                }
            }
        }

        /// <summary>
        /// Creates a Cosmos SDK Client with the given credentials and auth type.
        /// </summary>
        /// <param name="credentials">Account credentials</param>
        /// <param name="authType">Auth type to connect to Cosmos SDK</param>
        /// <returns>A Cosmos Client instance that will be used for all requests</returns>
        /// <exception cref="ArgumentException"></exception>
        public static CosmosClient GetCosmosClient(
            CosmosDBCredentialForScanner credentials,
            CosmosDBAuthType authType,
            CosmosDBApiTypes apiType)
        {
            CosmosClientOptions options = new()
            {
                ConnectionMode = ConnectionMode.Direct,
                ApplicationName = "CmkMigrationScanner",
                RequestTimeout = TimeSpan.FromMinutes(3),
                MaxRetryAttemptsOnRateLimitedRequests = 5,
                MaxTcpConnectionsPerEndpoint = 200,
                IdleTcpConnectionTimeout = TimeSpan.FromMinutes(20),
                OpenTcpConnectionTimeout = TimeSpan.FromSeconds(30),
            };

            // The public SDK does not expose the API-type option for metadata requests.
            if (apiType == CosmosDBApiTypes.Gremlin || apiType == CosmosDBApiTypes.Table)
            {
                options.HttpClientFactory = () => new HttpClient
                {
                    DefaultRequestHeaders = { { "x-ms-cosmos-apitype", apiType.ToString() } }
                };
            }

            switch (authType)
            {
                case CosmosDBAuthType.ConnectionString:
                    return new(
                        connectionString: credentials.ConnectionString,
                        options);

                case CosmosDBAuthType.AccountKey:
                    return new(
                        accountEndpoint: credentials.Hostname,
                        authKeyOrResourceToken: credentials.AccountKey,
                        options);

                case CosmosDBAuthType.AAD:
                    TokenCredential servicePrincipal = new ClientSecretCredential(
                        credentials.TenantId,
                        credentials.ClientId,
                        credentials.ClientSecret);
                    return new(
                        accountEndpoint: credentials.Hostname,
                        tokenCredential: servicePrincipal,
                        options);

                default:
                    throw new ArgumentException("Invalid CosmosDBAuthType");
            }
        }

        /// <summary>
        /// Scanner initializer. It will connect to the Cosmos DB account and scan for documents.
        /// </summary>
        /// <param name="credentials">Account credentials</param>
        /// <param name="authType">Auth type to connect to Cosmos SDK</param>
        /// <returns>The Scanner Result. See ScannerResult enum for guidance</returns>
        /// <exception cref="TaskCanceledException"></exception>
        public static async Task<ScannerResult> ScanWithCosmosClientAsync(
            CosmosDBCredentialForScanner credentials,
            CosmosDBAuthType authType,
            CosmosDBApiTypes apiType,
            int exponentialBaseValue)
        {
            using CancellationTokenSource migrationFailedTokenSource = new();

            // Initialize the Cosmos client
            using CosmosClient client = GetCosmosClient(
                credentials,
                authType,
                apiType);

            // Cosmos DB Client connected!
            CmkScannerUtility.WriteScannerUpdate("Credentials validated.");

            // Get all containers and databases from the account.
            List<DatabaseAndContainer> containers;
            try
            {
                containers = await GetAllContainersAsync(client);
                CmkScannerUtility.WriteScannerUpdate($"Found {containers.Count} container(s) in the account.");
            }
            catch (Exception e)
            {
                CmkScannerUtility.WriteScannerUpdate(
                    $"ERROR: Unexpected error when fetching containers from account. Exception: {e}",
                    ConsoleColor.Red);

                return ScannerResult.UnexpectedErrorFound;
            }

            // Atomic flags used as integers to be able to use Interlocked.Exchange between threads.
            int unexpectedError = 0;
            int bigIdFound = 0;

            List<Task> tasks = containers.Select(dbAndCont => Task.Run(async () =>
            {
                try
                {
                    migrationFailedTokenSource.Token.ThrowIfCancellationRequested();
                    CmkScannerUtility.WriteScannerUpdate(
                        $"Scanning container {dbAndCont.Container} in database {dbAndCont.Database}. Current time: {DateTime.Now}...");
                    bool wereDocumentsWithBigIdsFound = await CosmosClientScanner.SearchForDocumentsWithBigIdsAsync(
                        client,
                        CosmosClientScanner.Query,
                        dbAndCont.Database,
                        dbAndCont.Container,
                        exponentialBaseValue,
                        migrationFailedTokenSource.Token);

                    if (wereDocumentsWithBigIdsFound)
                    {
                        Interlocked.Exchange(ref bigIdFound, 1);
                        migrationFailedTokenSource.Cancel();
                    }
                    else
                    {
                        CmkScannerUtility.WriteScannerUpdate(
                            $"Scanning container {dbAndCont.Container} in database {dbAndCont.Database} finished. There were no big IDs found.",
                            ConsoleColor.Green);
                    }
                }
                catch (OperationCanceledException) when (migrationFailedTokenSource.IsCancellationRequested)
                {
                    CmkScannerUtility.WriteScannerUpdate(
                        $"Scanning container {dbAndCont.Container} in database {dbAndCont.Database} stopped because another scan ended the operation.");
                }
                catch (Exception e)
                {
                    Interlocked.Exchange(ref unexpectedError, 1);
                    CmkScannerUtility.WriteScannerUpdate(
                        $"ERROR: Scanning container {dbAndCont.Container} in database {dbAndCont.Database} failed: {e}",
                        ConsoleColor.Red);
                    migrationFailedTokenSource.Cancel();
                }
            })).ToList();

            // Wait for all tasks to finish.
            CmkScannerUtility.WriteScannerUpdate("Scanning...");
            await Task.WhenAll(tasks);

            return unexpectedError == 1
                ? ScannerResult.UnexpectedErrorFound
                : bigIdFound == 1
                    ? ScannerResult.CmkMigrationIsInvalid
                    : ScannerResult.CmkMigrationIsValid;
        }

    }
}