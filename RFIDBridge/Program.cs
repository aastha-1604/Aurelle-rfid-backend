using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using ModuleTech;

namespace RFIDBridge
{
    internal class Program
    {
        // =====================================================
        // 1. CONFIGURATION
        // =====================================================

        private const string ReaderIp = "192.168.1.100";

        private const string ApiUrl =
            "http://127.0.0.1:8001/api/rfid/tag-batch";

        private const string CloudApiUrl =
            "https://aurelle-rfid-backend.onrender.com/api/rfid/tag-batch";

        private static readonly string CloudApiKey =
            (Environment.GetEnvironmentVariable("AURELLE_RFID_API_KEY") ?? "").Trim();

        private static bool CloudEnabled { get { return CloudApiKey.Length > 0; } }

        private const string ReaderId = "READER_001";

        private const int BatchIntervalMs = 150;

        private const int MaxBatchSize = 256;

        private const int QueueCapacity = 1024;

        private const double MaxObservationAgeMs = 1000;

        private static readonly CultureInfo Inv =
            CultureInfo.InvariantCulture;

        private static Reader reader;

        private static readonly HttpClient httpClient =
            new HttpClient(
                new HttpClientHandler
                {
                    UseProxy = false
                })
            {
                Timeout = TimeSpan.FromMilliseconds(1000)
            };

        // Separate transport: cloud timeouts cannot block local HTTP requests.
        private static readonly HttpClient cloudClient = new HttpClient(
            new HttpClientHandler { AllowAutoRedirect = false })
        {
            Timeout = TimeSpan.FromMilliseconds(1000)
        };

        private static readonly object queueLock =
            new object();

        private static readonly Queue<Observation> queue =
            new Queue<Observation>();

        private static readonly Queue<Observation> cloudQueue = new Queue<Observation>();
        private static long cloudDropped = 0;
        private static long cloudBatches = 0;
        private static long cloudErrors = 0;
        private static long cloudAckMs = 0;
        private static string cloudLastError = "None";

        private static readonly CancellationTokenSource stop =
            new CancellationTokenSource();

        private static int accepting = 0;

        private static int readerFault = 0;

        private static long received = 0;

        private static long sent = 0;

        private static long batchesSent = 0;

        private static long dropped = 0;

        private static long invalid = 0;

        private static long apiErrors = 0;

        private static long readerErrors = 0;

        private static long lastAckMs = 0;

        private static string lastObservation =
            "Waiting for RFID observations";

        private static string lastError = "None";


        // =====================================================
        // 2. RFID OBSERVATION MODEL
        // =====================================================

        private sealed class Observation
        {
            public string Epc;

            public int Antenna;

            public double Rssi;

            public long ReadCount;

            public double Frequency;

            public DateTimeOffset Timestamp;

            public long Clock;
        }


        // =====================================================
        // 3. MAIN PROGRAM
        // =====================================================

        static void Main(string[] args)
        {
            Console.WriteLine(
                "=========================================="
            );

            Console.WriteLine(
                "     AURELLE RFID + RTLS BRIDGE V2"
            );

            Console.WriteLine(
                "=========================================="
            );

            Console.WriteLine("Reader IP: " + ReaderIp);

            Console.WriteLine("API: " + ApiUrl);
            Console.WriteLine(CloudEnabled
                ? "Cloud API: " + CloudApiUrl
                : "Cloud disabled: AURELLE_RFID_API_KEY not set (local only).");

            try
            {
                // Existing reader connection retained.
                // Verify the authorized regional configuration
                // before operating the RFID reader.

                reader = Reader.Create(
                    ReaderIp,
                    Region.NA,
                    1
                );

                reader.TagsRead += OnTagsRead;

                reader.ReadException += OnReadException;

                Console.WriteLine();

                Console.WriteLine(
                    "Reader connected successfully."
                );

                Console.WriteLine();

                Console.WriteLine("1 - Inventory Mode");

                Console.WriteLine(
                    "2 - Register Jewellery Tag"
                );

                Console.Write("Enter choice: ");

                string choice = Console.ReadLine();

                if (choice == "1")
                {
                    RunInventoryMode();
                }
                else if (choice == "2")
                {
                    RunRegistrationMode();
                }
                else
                {
                    Console.WriteLine("Invalid choice.");
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine(
                    "BRIDGE ERROR: " + ex
                );
            }
            finally
            {
                if (reader != null)
                {
                    try
                    {
                        reader.TagsRead -= OnTagsRead;

                        reader.ReadException -=
                            OnReadException;

                        reader.Disconnect();

                        Console.WriteLine(
                            "Reader disconnected."
                        );
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine(
                            "Disconnect error: "
                            + ex.Message
                        );
                    }
                }

                httpClient.Dispose();
                cloudClient.Dispose();

                stop.Dispose();
            }

            Console.WriteLine();

            Console.WriteLine("Press ENTER to close.");

            Console.ReadLine();
        }


        // =====================================================
        // 4. EXISTING RFID INVENTORY CONFIGURATION
        // =====================================================

        private static void ConfigureInventory()
        {
            // Preserve the existing working SDK settings.

            reader.ParamSet(
                "EmbededCmdOfInventory",
                null
            );

            reader.ParamSet(
                "AccessPassword",
                (uint)0
            );

            reader.ParamSet(
                "Gen2Qvalue",
                -1
            );

            reader.ParamSet(
                "Gen2Target",
                ModuleTech.Gen2.Target.A
            );

            reader.ParamSet(
                "Gen2Session",
                (ModuleTech.Gen2.Session)0
            );


            // =================================================
            // NORMAL INVENTORY MODE
            // =================================================

            BackReadOption bro =
                new BackReadOption();

            bro.IsFastRead = false;

            bro.ReadDuration = 150;

            bro.ReadInterval = 0;


            // =================================================
            // RFID METADATA FOR RTLS
            // =================================================

            BackReadOption.FastReadTagMetaData metadata =
                new BackReadOption.FastReadTagMetaData();

            metadata.IsEmdData = true;

            metadata.IsFrequency = true;

            metadata.IsReadCnt = true;

            metadata.IsRSSI = true;

            metadata.IsTimestamp = true;

            metadata.IsAntennaID = true;

            metadata.IsRFU = true;

            bro.FRTMetadata = metadata;

            reader.ParamSet(
                "BackReadOption",
                bro
            );


            // =================================================
            // ANTENNA AND READ PLAN
            // =================================================

            int[] antennas = { 1 };

            SimpleReadPlan readPlan =
                new SimpleReadPlan(
                    TagProtocol.GEN2,
                    antennas,
                    30
                );

            reader.ParamSet(
                "ReadPlan",
                readPlan
            );

            reader.ParamSet(
                "Singulation",
                null
            );

            Console.WriteLine(
                "Existing inventory configuration loaded."
            );
        }


        // =====================================================
        // 5. INVENTORY MODE
        // =====================================================

        private static void RunInventoryMode()
        {
            Task sender = null;
            Task cloudSender = null;

            bool startAttempted = false;

            try
            {
                ConfigureInventory();

                Volatile.Write(
                    ref readerFault,
                    0
                );

                Volatile.Write(
                    ref accepting,
                    1
                );

                startAttempted = true;

                reader.StartReading();


                // Start a single controlled batch sender.

                sender = Task.Run(
                    () => SendBatchLoopAsync(stop.Token)
                );
                if (CloudEnabled)
                    cloudSender = Task.Run(() => SendCloudLoopAsync(stop.Token));

                Console.WriteLine();

                Console.WriteLine(
                    "=========================================="
                );

                Console.WriteLine(
                    "RFID + RTLS INVENTORY RUNNING"
                );

                Console.WriteLine(
                    "=========================================="
                );

                Console.WriteLine(
                    "Batch transmission enabled."
                );

                Console.WriteLine(
                    "Heartbeat transmission enabled."
                );

                Console.WriteLine(
                    "Place RFID tags on the reader."
                );

                Console.WriteLine(
                    "Press ENTER to stop inventory."
                );

                Console.ReadLine();
            }
            catch (Exception ex)
            {
                Console.WriteLine(
                    "INVENTORY ERROR: " + ex
                );
            }
            finally
            {
                Volatile.Write(
                    ref accepting,
                    0
                );

                stop.Cancel();

                if (startAttempted)
                {
                    try
                    {
                        reader.StopReading();
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine(
                            "Stop error: " + ex.Message
                        );
                    }
                }

                if (sender != null)
                {
                    try
                    {
                        sender.GetAwaiter().GetResult();
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine(
                            "Sender stopped: " + ex.Message
                        );
                    }
                }

                if (cloudSender != null)
                {
                    try { cloudSender.GetAwaiter().GetResult(); }
                    catch (Exception ex) { Console.WriteLine("Cloud sender stopped: " + ex.Message); }
                }

                lock (queueLock)
                {
                    Interlocked.Add(ref cloudDropped, cloudQueue.Count);
                    cloudQueue.Clear();
                    Interlocked.Add(
                        ref dropped,
                        queue.Count
                    );

                    queue.Clear();
                }

                // Inform backend that inventory has stopped.

                if (sender != null)
                {
                    SendOfflineAsync()
                        .GetAwaiter()
                        .GetResult();
                }

                if (cloudSender != null)
                    SendCloudOfflineAsync().GetAwaiter().GetResult();

                PrintStats();

                Console.WriteLine("Inventory stopped.");
            }
        }


        // =====================================================
        // 6. RFID TAG CALLBACK
        // =====================================================

        private static void OnTagsRead(
            object sender,
            Reader.TagsReadEventArgs e)
        {
            if (
                Volatile.Read(ref accepting) == 0
                || e == null
                || e.Tags == null
            )
            {
                return;
            }

            lock (queueLock)
            {
                if (Volatile.Read(ref accepting) == 0)
                {
                    return;
                }

                DateTimeOffset observedAt =
                    DateTimeOffset.UtcNow;

                long observedClock =
                    Stopwatch.GetTimestamp();

                foreach (TagReadData tag in e.Tags)
                {
                    Interlocked.Increment(
                        ref received
                    );

                    try
                    {
                        string epc =
                            (tag.EPCString ?? "")
                            .Trim()
                            .ToUpperInvariant();

                        if (epc.Length == 0)
                        {
                            Interlocked.Increment(
                                ref invalid
                            );

                            continue;
                        }

                        var observation = new Observation
                        {
                            Epc = epc,

                            Antenna =
                                Convert.ToInt32(
                                    tag.Antenna
                                ),

                            Rssi =
                                Convert.ToDouble(
                                    tag.Rssi
                                ),

                            ReadCount =
                                Convert.ToInt64(
                                    tag.ReadCount
                                ),

                            Frequency =
                                Convert.ToDouble(
                                    tag.Frequency
                                ),

                            Timestamp = observedAt,

                            Clock = observedClock
                        };


                        // Validate RFID observation.

                        if (
                            double.IsNaN(observation.Rssi)

                            || double.IsInfinity(
                                observation.Rssi
                            )

                            || double.IsNaN(
                                observation.Frequency
                            )

                            || double.IsInfinity(
                                observation.Frequency
                            )

                            || observation.ReadCount < 0
                        )
                        {
                            Interlocked.Increment(
                                ref invalid
                            );

                            continue;
                        }


                        // A valid tag observation indicates
                        // recovery from a reported reader fault.

                        Volatile.Write(
                            ref readerFault,
                            0
                        );


                        // Preserve latest RFID information.

                        Volatile.Write(
                            ref lastObservation,

                            observation.Epc

                            + " | RSSI="
                            + observation.Rssi.ToString(Inv)

                            + " | Ant="
                            + observation.Antenna

                            + " | Freq="
                            + observation.Frequency.ToString(Inv)

                            + " | Reads="
                            + observation.ReadCount
                        );


                        // Bounded queue prevents memory growth.

                        if (queue.Count >= QueueCapacity)
                        {
                            queue.Dequeue();

                            Interlocked.Increment(
                                ref dropped
                            );
                        }

                        queue.Enqueue(observation);
                        if (CloudEnabled)
                        {
                            if (cloudQueue.Count >= QueueCapacity)
                            {
                                cloudQueue.Dequeue();
                                Interlocked.Increment(ref cloudDropped);
                            }
                            cloudQueue.Enqueue(observation);
                        }
                    }
                    catch (Exception ex)
                    {
                        Interlocked.Increment(
                            ref invalid
                        );

                        Volatile.Write(
                            ref lastError,
                            "Observation: " + ex.Message
                        );
                    }
                }
            }
        }


        // =====================================================
        // 7. OBSERVATION AGE
        // =====================================================

        private static double AgeMs(
            Observation observation)
        {
            return
                (
                    Stopwatch.GetTimestamp()
                    - observation.Clock
                )
                * 1000.0
                / Stopwatch.Frequency;
        }


        // =====================================================
        // 8. GET NEXT RFID BATCH
        // =====================================================

        private static List<Observation> GetNextBatch()
        {
            var batch = new List<Observation>();

            lock (queueLock)
            {
                while (
                    queue.Count > 0
                    && batch.Count < MaxBatchSize
                )
                {
                    Observation observation =
                        queue.Dequeue();

                    if (
                        AgeMs(observation)
                        > MaxObservationAgeMs
                    )
                    {
                        Interlocked.Increment(
                            ref dropped
                        );

                        continue;
                    }

                    batch.Add(observation);
                }
            }

            return batch;
        }


        // =====================================================
        // 9. BATCH TRANSMISSION + HEARTBEAT ENGINE
        // =====================================================

        private static async Task SendBatchLoopAsync(
            CancellationToken token)
        {
            long previousDropped = 0;

            long previousInvalid = 0;

            bool previousFailure = false;

            var statsClock = Stopwatch.StartNew();

            try
            {
                while (!token.IsCancellationRequested)
                {
                    await Task.Delay(
                        BatchIntervalMs,
                        token
                    ).ConfigureAwait(false);


                    // Collect observations into one batch.

                    List<Observation> batch =
                        GetNextBatch();

                    long currentDropped =
                        Interlocked.Read(ref dropped);

                    long currentInvalid =
                        Interlocked.Read(ref invalid);


                    // Reader health information.

                    bool readerHealthy =
                        Volatile.Read(ref readerFault) == 0;


                    // Transport health information.

                    bool transportHealthy =
                        !previousFailure

                        && currentDropped == previousDropped

                        && currentInvalid == previousInvalid;


                    // Empty batches are also transmitted.
                    // These act as heartbeat messages.

                    string json = BuildBatchJson(
                        batch,
                        readerHealthy,
                        transportHealthy
                    );

                    var timer = Stopwatch.StartNew();

                    try
                    {
                        using (
                            var content = new StringContent(
                                json,
                                Encoding.UTF8,
                                "application/json"
                            )
                        )
                        using (
                            var response =
                                await httpClient.PostAsync(
                                    ApiUrl,
                                    content,
                                    token
                                ).ConfigureAwait(false)
                        )
                        {
                            if (response.IsSuccessStatusCode)
                            {
                                Interlocked.Add(
                                    ref sent,
                                    batch.Count
                                );

                                Interlocked.Increment(
                                    ref batchesSent
                                );

                                Interlocked.Exchange(
                                    ref lastAckMs,
                                    timer.ElapsedMilliseconds
                                );

                                previousDropped =
                                    currentDropped;

                                previousInvalid =
                                    currentInvalid;

                                previousFailure = false;

                                Volatile.Write(
                                    ref lastError,
                                    "None"
                                );
                            }
                            else
                            {
                                Interlocked.Increment(
                                    ref apiErrors
                                );

                                Interlocked.Add(
                                    ref dropped,
                                    batch.Count
                                );

                                previousFailure = true;

                                string body =
                                    await response.Content
                                    .ReadAsStringAsync()
                                    .ConfigureAwait(false);

                                Volatile.Write(
                                    ref lastError,

                                    "HTTP "
                                    + (int)response.StatusCode
                                    + " | " + body
                                );
                            }
                        }
                    }
                    catch (OperationCanceledException)
                    {
                        Interlocked.Add(
                            ref dropped,
                            batch.Count
                        );

                        if (token.IsCancellationRequested)
                        {
                            break;
                        }

                        Interlocked.Increment(
                            ref apiErrors
                        );

                        previousFailure = true;

                        Volatile.Write(
                            ref lastError,
                            "FastAPI request timed out"
                        );
                    }
                    catch (Exception ex)
                    {
                        Interlocked.Increment(
                            ref apiErrors
                        );

                        Interlocked.Add(
                            ref dropped,
                            batch.Count
                        );

                        previousFailure = true;

                        Volatile.Write(
                            ref lastError,
                            "FastAPI: " + ex.Message
                        );
                    }


                    // Display performance every second.

                    if (
                        statsClock.ElapsedMilliseconds
                        >= 1000
                    )
                    {
                        PrintStats();

                        statsClock.Restart();
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // Normal shutdown.
            }
        }


        // =====================================================
        // 10. SEND OFFLINE STATUS
        // =====================================================

        // Cloud batches and heartbeats are independent of the local sender.
        private static List<Observation> GetNextCloudBatch()
        {
            var batch = new List<Observation>();
            lock (queueLock)
            {
                while (cloudQueue.Count > 0 && batch.Count < MaxBatchSize)
                {
                    Observation observation = cloudQueue.Dequeue();
                    if (AgeMs(observation) > MaxObservationAgeMs)
                        Interlocked.Increment(ref cloudDropped);
                    else
                        batch.Add(observation);
                }
            }
            return batch;
        }

        private static async Task SendCloudLoopAsync(CancellationToken token)
        {
            long previousDropped = 0;
            long previousInvalid = 0;
            bool previousFailure = false;
            try
            {
                while (!token.IsCancellationRequested)
                {
                    await Task.Delay(BatchIntervalMs, token).ConfigureAwait(false);
                    var batch = GetNextCloudBatch();
                    long currentDropped = Interlocked.Read(ref cloudDropped);
                    long currentInvalid = Interlocked.Read(ref invalid);
                    bool readerHealthy = Volatile.Read(ref readerFault) == 0;
                    bool transportHealthy = !previousFailure
                        && currentDropped == previousDropped
                        && currentInvalid == previousInvalid;
                    string json = BuildBatchJson(batch, readerHealthy, transportHealthy);
                    var timer = Stopwatch.StartNew();
                    try
                    {
                        await PostCloudAsync(json, token).ConfigureAwait(false);
                        Interlocked.Increment(ref cloudBatches);
                        Interlocked.Exchange(ref cloudAckMs, timer.ElapsedMilliseconds);
                        previousDropped = currentDropped;
                        previousInvalid = currentInvalid;
                        previousFailure = false;
                        Volatile.Write(ref cloudLastError, "None");
                    }
                    catch (Exception ex)
                    {
                        Interlocked.Add(ref cloudDropped, batch.Count);
                        if (token.IsCancellationRequested) break;
                        Interlocked.Increment(ref cloudErrors);
                        previousFailure = true;
                        Volatile.Write(ref cloudLastError, ex.Message);
                    }
                }
            }
            catch (OperationCanceledException) { }
        }

        private static async Task PostCloudAsync(string json, CancellationToken token)
        {
            using (var request = new HttpRequestMessage(HttpMethod.Post, CloudApiUrl))
            {
                request.Headers.Add("X-API-Key", CloudApiKey);
                request.Content = new StringContent(json, Encoding.UTF8, "application/json");
                using (var response = await cloudClient.SendAsync(request, token).ConfigureAwait(false))
                {
                    if (!response.IsSuccessStatusCode)
                        throw new HttpRequestException("Cloud HTTP " + (int)response.StatusCode);
                }
            }
        }

        private static async Task SendCloudOfflineAsync()
        {
            try
            {
                await PostCloudAsync(BuildBatchJson(new List<Observation>(), false, false),
                    CancellationToken.None).ConfigureAwait(false);
                Console.WriteLine("Cloud backend notified: Reader offline.");
            }
            catch (Exception ex)
            {
                Console.WriteLine("Cloud offline notification error: " + ex.Message);
            }
        }

        private static async Task SendOfflineAsync()
        {
            try
            {
                string json = BuildBatchJson(
                    new List<Observation>(),
                    false,
                    false
                );

                using (
                    var content = new StringContent(
                        json,
                        Encoding.UTF8,
                        "application/json"
                    )
                )
                using (
                    var response =
                        await httpClient.PostAsync(
                            ApiUrl,
                            content
                        ).ConfigureAwait(false)
                )
                {
                    Console.WriteLine(
                        response.IsSuccessStatusCode

                        ? "Backend notified: Reader offline."

                        : "Unable to report offline status."
                    );
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine(
                    "Offline notification error: "
                    + ex.Message
                );
            }
        }


        // =====================================================
        // 11. JSON STRING FORMATTING
        // =====================================================

        private static string JsonString(string value)
        {
            var builder = new StringBuilder("\"");

            foreach (char c in value)
            {
                if (c == '\\' || c == '"')
                {
                    builder.Append('\\').Append(c);
                }
                else if (c < 32)
                {
                    builder.Append("\\u");

                    builder.Append(
                        ((int)c).ToString("x4", Inv)
                    );
                }
                else
                {
                    builder.Append(c);
                }
            }

            return builder.Append('"').ToString();
        }


        // =====================================================
        // 12. SINGLE RFID OBSERVATION JSON
        // =====================================================

        private static string ToJson(
            Observation observation)
        {
            return

                "{\"epc\":"
                + JsonString(observation.Epc)

                + ",\"antenna\":"
                + observation.Antenna.ToString(Inv)

                + ",\"rssi\":"
                + observation.Rssi.ToString("R", Inv)

                + ",\"read_count\":"
                + observation.ReadCount.ToString(Inv)

                + ",\"frequency\":"
                + observation.Frequency.ToString("R", Inv)

                + ",\"timestamp\":"
                + JsonString(
                    observation.Timestamp.ToString("o", Inv)
                )

                + ",\"reader_id\":"
                + JsonString(ReaderId)

                + "}";
        }


        // =====================================================
        // 13. BUILD COMPLETE BATCH JSON
        // =====================================================

        private static string BuildBatchJson(
            List<Observation> batch,
            bool readerHealthy,
            bool transportHealthy)
        {
            var payload = new StringBuilder();

            payload.Append("{\"reader_id\":");

            payload.Append(JsonString(ReaderId));

            payload.Append(",\"reader_ok\":");

            payload.Append(
                readerHealthy ? "true" : "false"
            );

            payload.Append(",\"stream_ok\":");

            payload.Append(
                transportHealthy ? "true" : "false"
            );

            payload.Append(",\"observations\":[");

            for (int i = 0; i < batch.Count; i++)
            {
                if (i > 0)
                {
                    payload.Append(",");
                }

                payload.Append(
                    ToJson(batch[i])
                );
            }

            payload.Append("]}");

            return payload.ToString();
        }


        // =====================================================
        // 14. LIVE PERFORMANCE MONITORING
        // =====================================================

        private static void PrintStats()
        {
            int pending;

            lock (queueLock)
            {
                pending = queue.Count;
            }

            Console.WriteLine();

            Console.WriteLine(
                "------------------------------------------"
            );

            Console.WriteLine(

                "READ="
                + Interlocked.Read(ref received)

                + " | SENT="
                + Interlocked.Read(ref sent)

                + " | BATCHES="
                + Interlocked.Read(ref batchesSent)

                + " | QUEUE="
                + pending

                + " | DROPPED="
                + Interlocked.Read(ref dropped)

                + " | INVALID="
                + Interlocked.Read(ref invalid)

                + " | API_ERRORS="
                + Interlocked.Read(ref apiErrors)

                + " | READER_ERRORS="
                + Interlocked.Read(ref readerErrors)

                + " | LAST_ACK_MS="
                + Interlocked.Read(ref lastAckMs)
            );

            Console.WriteLine(
                Volatile.Read(ref lastObservation)
            );

            Console.WriteLine(
                "READER_OK="
                + (Volatile.Read(ref readerFault) == 0)
            );

            if (CloudEnabled)
            {
                Console.WriteLine("CLOUD_BATCHES=" + Interlocked.Read(ref cloudBatches)
                    + " | CLOUD_ERRORS=" + Interlocked.Read(ref cloudErrors)
                    + " | CLOUD_DROPPED=" + Interlocked.Read(ref cloudDropped)
                    + " | CLOUD_ACK_MS=" + Interlocked.Read(ref cloudAckMs));
                string cloudError = Volatile.Read(ref cloudLastError);
                if (cloudError != "None") Console.WriteLine("Cloud error: " + cloudError);
            }

            string error =
                Volatile.Read(ref lastError);

            if (error != "None")
            {
                Console.WriteLine(
                    "Last error: " + error
                );
            }

            Console.WriteLine(
                "------------------------------------------"
            );
        }


        // =====================================================
        // 15. RFID READER ERROR HANDLING
        // =====================================================

        private static void OnReadException(
            object sender,
            Reader.ReadExceptionEventArgs e)
        {
            Interlocked.Increment(
                ref readerErrors
            );

            Volatile.Write(
                ref readerFault,
                1
            );

            Volatile.Write(
                ref lastError,

                "Reader: "

                + (
                    e != null

                    && e.ReaderException != null

                    ? e.ReaderException.ToString()

                    : "Unknown reader error"
                )
            );
        }


        // =====================================================
        // 16. JEWELLERY REGISTRATION MODE
        // =====================================================

        private static void RunRegistrationMode()
        {
            Console.WriteLine();

            Console.WriteLine(
                "=========================================="
            );

            Console.WriteLine(
                "     JEWELLERY TAG REGISTRATION"
            );

            Console.WriteLine(
                "=========================================="
            );

            Console.Write(
                "Enter jewellery number (1-25): "
            );

            int jewelleryNumber;

            if (
                !int.TryParse(
                    Console.ReadLine(),
                    out jewelleryNumber
                )

                || jewelleryNumber < 1

                || jewelleryNumber > 25
            )
            {
                Console.WriteLine(
                    "Jewellery number must be 1-25."
                );

                return;
            }

            Console.WriteLine(
                "Article ID : JWL"
                + jewelleryNumber.ToString("D5")
            );

            Console.WriteLine(
                "64-bit EPC : "
                + jewelleryNumber.ToString("X16")
            );

            Console.WriteLine(
                "Physical EPC writing is currently disabled."
            );
        }
    }
}