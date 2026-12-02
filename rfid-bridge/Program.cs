using System;
using System.Collections.Generic;
using ModuleTech;

namespace RFIDBridge
{
    class Program
    {
        private const string ReaderIp = "192.168.1.100";

        private static Reader reader;

        static void Main(string[] args)
        {
            Console.WriteLine("======================================");
            Console.WriteLine("SMART JEWELLERY RFID BRIDGE");
            Console.WriteLine("======================================");
            Console.WriteLine();

            try
            {
                // -------------------------------------------------
                // 1. CONNECT TO READER
                // Same basic connection method used by ReaderUI SDK
                // -------------------------------------------------

                Console.WriteLine("Connecting to RFID reader...");
                Console.WriteLine("Reader IP: " + ReaderIp);

                reader = Reader.Create(
                    ReaderIp,
                    Region.NA,
                    1
                );

                Console.WriteLine("Reader connected successfully!");
                Console.WriteLine();


                // -------------------------------------------------
                // 2. REGISTER EVENTS
                // -------------------------------------------------

                reader.TagsRead += OnTagsRead;
                reader.ReadException += OnReadException;

                Console.WriteLine("Tag event registered.");
                Console.WriteLine("Read exception event registered.");
                Console.WriteLine();


                // -------------------------------------------------
                // 3. READ BASIC READER INFORMATION
                //
                // ReaderUI performs parameter reads after connection.
                // These also make sure ModuleAPI has loaded the
                // reader configuration before inventory starts.
                // -------------------------------------------------

                try
                {
                    string hardwareVersion =
                        (string)reader.ParamGet("HardwareVersion");

                    Console.WriteLine(
                        "Hardware Version: " + hardwareVersion
                    );
                }
                catch (Exception ex)
                {
                    Console.WriteLine(
                        "HardwareVersion read skipped: " +
                        ex.Message
                    );
                }


                try
                {
                    string softwareVersion =
                        (string)reader.ParamGet("SoftwareVersion");

                    Console.WriteLine(
                        "Software Version: " + softwareVersion
                    );
                }
                catch (Exception ex)
                {
                    Console.WriteLine(
                        "SoftwareVersion read skipped: " +
                        ex.Message
                    );
                }


                // -------------------------------------------------
                // 4. LOAD FREQUENCY HOP TABLE
                //
                // IMPORTANT:
                // The manufacturer's InventoryView reads this
                // before configuring/starting inventory.
                // -------------------------------------------------

                try
                {
                    int[] hopTable =
                        (int[])reader.ParamGet("FrequencyHopTable");

                    Console.WriteLine(
                        "Frequency Hop Table loaded."
                    );

                    Console.WriteLine(
                        "Frequency count: " + hopTable.Length
                    );

                    foreach (int frequency in hopTable)
                    {
                        Console.WriteLine(
                            "Frequency: " + frequency
                        );
                    }
                }
                catch (Exception ex)
                {
                    Console.WriteLine();
                    Console.WriteLine(
                        "FREQUENCY TABLE ERROR:"
                    );

                    Console.WriteLine(ex.ToString());

                    throw;
                }


                // -------------------------------------------------
                // 5. BACK READ OPTION
                // Mirrors InventoryView.xaml.cs
                // -------------------------------------------------

                BackReadOption bro = new BackReadOption();

                // Start with NORMAL inventory.
                // Do not enable Ex10 fast mode.
                bro.IsFastRead = false;

                bro.ReadDuration = 150;
                bro.ReadInterval = 0;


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

                Console.WriteLine();
                Console.WriteLine(
                    "BackReadOption configured."
                );


                // -------------------------------------------------
                // 6. ANTENNA
                // -------------------------------------------------

                int[] antennas = new int[] { 1 };

                Console.WriteLine(
                    "Using antenna 1."
                );


                // -------------------------------------------------
                // 7. GEN2 READ PLAN
                //
                // This matches InventoryView:
                //
                // new SimpleReadPlan(
                //     TagProtocol.GEN2,
                //     invants.ToArray(),
                //     30
                // )
                // -------------------------------------------------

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

                Console.WriteLine(
                    "GEN2 ReadPlan configured."
                );


                // -------------------------------------------------
                // 8. SINGULATION / FILTER
                //
                // SDK's GetTagFilter(1) returns null when no
                // inventory filter is enabled.
                // -------------------------------------------------

                reader.ParamSet(
                    "Singulation",
                    null
                );

                Console.WriteLine(
                    "Singulation configured."
                );


                // -------------------------------------------------
                // 9. START INVENTORY
                // -------------------------------------------------

                Console.WriteLine();
                Console.WriteLine(
                    "Starting RFID inventory..."
                );

                reader.StartReading();


                Console.WriteLine();
                Console.WriteLine(
                    "======================================"
                );

                Console.WriteLine(
                    "RFID BRIDGE IS RUNNING"
                );

                Console.WriteLine(
                    "======================================"
                );

                Console.WriteLine();

                Console.WriteLine(
                    "Reader -> ModuleAPI -> C# Bridge"
                );

                Console.WriteLine();

                Console.WriteLine(
                    "Place ONE RFID tag near antenna 1."
                );

                Console.WriteLine();

                Console.WriteLine(
                    "Waiting for EPC..."
                );

                Console.WriteLine();

                Console.WriteLine(
                    "Press ENTER to stop inventory."
                );


                Console.ReadLine();


                // -------------------------------------------------
                // 10. STOP INVENTORY
                // -------------------------------------------------

                Console.WriteLine();
                Console.WriteLine(
                    "Stopping inventory..."
                );

                reader.StopReading();

                reader.Destroy();

                Console.WriteLine(
                    "Reader disconnected."
                );
            }

            catch (Exception ex)
            {
                Console.WriteLine();
                Console.WriteLine(
                    "======================================"
                );

                Console.WriteLine(
                    "RFID BRIDGE ERROR"
                );

                Console.WriteLine(
                    "======================================"
                );

                Console.WriteLine(ex.ToString());

                try
                {
                    if (reader != null)
                    {
                        reader.Destroy();
                    }
                }
                catch
                {
                }
            }

            Console.WriteLine();
            Console.WriteLine(
                "Press ENTER to close."
            );

            Console.ReadLine();
        }


        // =========================================================
        // TAG CALLBACK
        // =========================================================

        private static void OnTagsRead(
            object sender,
            Reader.TagsReadEventArgs e)
        {
            try
            {
                Console.WriteLine();
                Console.WriteLine(
                    "======================================"
                );

                Console.WriteLine(
                    ">>> TAG EVENT RECEIVED <<<"
                );

                Console.WriteLine(
                    "======================================"
                );


                if (e.Tags == null)
                {
                    Console.WriteLine(
                        "Tag collection is null."
                    );

                    return;
                }


                foreach (TagReadData tag in e.Tags)
                {
                    if (tag == null)
                        continue;

                    Console.WriteLine();
                    Console.WriteLine(
                        "RFID TAG DETECTED"
                    );

                    Console.WriteLine(
                        "EPC : " + tag.EPCString
                    );

                    Console.WriteLine(
                        "Antenna : " + tag.Antenna
                    );

                    Console.WriteLine(
                        "RSSI : " + tag.RSSI
                    );

                    Console.WriteLine(
                        "Read Count : " + tag.ReadCount
                    );

                    Console.WriteLine(
                        "--------------------------------------"
                    );
                }
            }

            catch (Exception ex)
            {
                Console.WriteLine();
                Console.WriteLine(
                    "TAG CALLBACK ERROR:"
                );

                Console.WriteLine(
                    ex.ToString()
                );
            }
        }


        // =========================================================
        // READER ASYNC ERROR CALLBACK
        // =========================================================

        private static void OnReadException(
            object sender,
            Reader.ReadExceptionEventArgs e)
        {
            Console.WriteLine();
            Console.WriteLine(
                "======================================"
            );

            Console.WriteLine(
                "RFID READ EXCEPTION"
            );

            Console.WriteLine(
                "======================================"
            );

            try
            {
                Console.WriteLine(
                    e.Exception.ToString()
                );
            }
            catch
            {
                Console.WriteLine(
                    "Unknown asynchronous reader error."
                );
            }

            Console.WriteLine(
                "======================================"
            );
        }
    }
}