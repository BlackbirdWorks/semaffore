using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace OfrepTests;

/// <summary>The relay under test: the real binary, a file store with flags.yaml served to Scenarios.ApiKey.</summary>
public sealed class Relay : IDisposable
{
    private static readonly TimeSpan ReadyTimeout = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan StopTimeout = TimeSpan.FromSeconds(10);
    private const int StartAttempts = 3;

    private const int SigTerm = 15;

    // what the relay logs when a listener cannot bind because the port is in use
    private const string PortTaken = "Address already in use";

    [System.Runtime.InteropServices.DllImport("libc", EntryPoint = "kill", SetLastError = true)]
    private static extern int Kill(int pid, int signal);

    private readonly Process _process;
    private readonly string _work;
    private readonly StringBuilder _log = new();

    public string Url { get; }

    private Relay(Process process, string work, string url)
    {
        _process = process;
        _work = work;
        Url = url;
    }

    private string Log
    {
        get
        {
            lock (_log)
            {
                return _log.ToString();
            }
        }
    }

    private static string Binary()
    {
        var env = Environment.GetEnvironmentVariable("RELAY_BIN");
        return !string.IsNullOrEmpty(env) ? env : Path.GetFullPath(Path.Combine(Scenarios.Dir, "..", "..", "target", "debug", "semaffore"));
    }

    /// <summary>Start on a free port; only a relay whose port was taken after the probe is started again.</summary>
    public static async Task<Relay> StartAsync(string flagsYaml)
    {
        InvalidOperationException? last = null;
        for (var attempt = 0; attempt < StartAttempts; attempt++)
        {
            try
            {
                return await StartOnceAsync(flagsYaml);
            }
            catch (RelayExitedException e) when (e.Message.Contains(PortTaken))
            {
                last = e;
            }
        }

        throw last!;
    }

    private sealed class RelayExitedException(string message) : InvalidOperationException(message);

    // Both listeners are held until both ports are known: a port given back before the next one is asked for can be
    // handed out again.
    private static (int Port, int OpsPort) FreePorts()
    {
        using var first = new TcpListener(IPAddress.Loopback, 0);
        using var second = new TcpListener(IPAddress.Loopback, 0);
        first.Start();
        second.Start();
        return (((IPEndPoint)first.LocalEndpoint).Port, ((IPEndPoint)second.LocalEndpoint).Port);
    }

    private static void Put(string store, string key, string content)
    {
        var target = Path.Combine(store, key);
        Directory.CreateDirectory(Path.GetDirectoryName(target)!);
        File.WriteAllText(target, content);
    }

    // The flag file first, the flag set file after it: the relay finds the flag set file and the file it names.
    private static void WriteStore(string store, string flagsYaml)
    {
        Put(store, "flags/integration.yaml", flagsYaml);
        Put(store, "flagsets/integration.yaml",
            $"name: integration\napiKeys: [{Scenarios.ApiKey}]\nflags:\n  - {{key: flags/integration.yaml}}\n");
    }

    private static async Task<Relay> StartOnceAsync(string flagsYaml)
    {
        var (port, opsPort) = FreePorts();
        var work = Directory.CreateTempSubdirectory("ofrep-relay-").FullName;
        var store = Path.Combine(work, "store");
        WriteStore(store, flagsYaml);
        var bootstrap = File.ReadAllText(Path.Combine(Scenarios.Dir, "..", "bootstrap.yaml"))
            .Replace("address: \":1031\"", $"address: \"127.0.0.1:{port}\"")
            .Replace("address: \":2031\"", $"address: \"127.0.0.1:{opsPort}\"")
            .Replace("path: ./openfeature/provider_tests/store", $"path: {store}")
            .Replace("pollInterval: 1s", "pollInterval: 1h");
        var cfg = Path.Combine(work, "bootstrap.yaml");
        File.WriteAllText(cfg, bootstrap);

        var info = new ProcessStartInfo(Binary()) { RedirectStandardOutput = true, RedirectStandardError = true };
        // the relay has no command line: the variable names the file. No variable of the suite overrides the file or
        // exports traces.
        foreach (var name in info.Environment.Keys.Where(k => k.StartsWith("SEMAPHORE_") || k.StartsWith("OTEL_")).ToList())
        {
            info.Environment.Remove(name);
        }

        info.Environment["SEMAPHORE_CONFIG"] = cfg;
        var process = Process.Start(info)!;
        var relay = new Relay(process, work, $"http://127.0.0.1:{port}");
        void Append(object _, DataReceivedEventArgs e)
        {
            lock (relay._log)
            {
                relay._log.AppendLine(e.Data);
            }
        }

        process.OutputDataReceived += Append;
        process.ErrorDataReceived += Append;
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();

        using var client = new HttpClient { Timeout = TimeSpan.FromSeconds(2) };
        var deadline = Stopwatch.StartNew();
        while (true)
        {
            if (process.HasExited)
            {
                // waits for the output readers: what the relay said last may not be in the log before that
                process.WaitForExit();
                Directory.Delete(work, true);
                throw new RelayExitedException($"relay exited ({process.ExitCode}): {relay.Log}");
            }

            // /readyz (served by the ops listener) answers for this process only once it logged the addresses it listens
            // on (another process may hold the port this one failed to bind), and it is still running
            var log = relay.Log;
            if (log.Contains($"\"address\":\"127.0.0.1:{port}\"") && log.Contains($"\"address\":\"127.0.0.1:{opsPort}\"")
                && await Ready(client, $"http://127.0.0.1:{opsPort}") && !process.HasExited)
            {
                return relay;
            }

            if (deadline.Elapsed > ReadyTimeout)
            {
                process.Kill();
                await process.WaitForExitAsync();
                Directory.Delete(work, true);
                throw new TimeoutException($"relay at {relay.Url} not ready: {relay.Log}");
            }

            await Task.Delay(50);
        }
    }

    private static async Task<bool> Ready(HttpClient client, string url)
    {
        try
        {
            using var res = await client.GetAsync($"{url}/readyz");
            return res.StatusCode == HttpStatusCode.OK;
        }
        catch (HttpRequestException)
        {
            return false;
        }
        catch (TaskCanceledException)
        {
            // the request did not answer within the timeout of the client: the relay is not ready yet
            return false;
        }
    }

    /// <summary>SIGTERM, then a kill after the bound; a relay that had to be killed fails the suite.</summary>
    public void Dispose()
    {
        var killed = false;
        if (!_process.HasExited)
        {
            Kill(_process.Id, SigTerm);
            if (!_process.WaitForExit(StopTimeout))
            {
                _process.Kill();
                _process.WaitForExit();
                killed = true;
            }
        }

        // the output readers end with the process
        _process.WaitForExit();
        Directory.Delete(_work, true);
        if (killed)
        {
            throw new InvalidOperationException($"the relay at {Url} did not exit {StopTimeout.TotalSeconds} s after SIGTERM and was killed: {Log}");
        }
    }
}
