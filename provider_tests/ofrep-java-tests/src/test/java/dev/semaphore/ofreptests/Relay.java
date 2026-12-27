package dev.semaphore.ofreptests;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/** The relay under test: the real binary, a file store with flags.yaml served to the key Scenarios.API_KEY. */
final class Relay implements AutoCloseable {
    private static final long READY_TIMEOUT_MS = 20_000;
    private static final long POLL_MS = 50;
    private static final int START_ATTEMPTS = 3;
    private static final long STOP_TIMEOUT_S = 10;
    // what the relay logs when a listener cannot bind because the port is in use
    private static final String PORT_TAKEN = "Address already in use";

    private final Process process;
    private final Path work;
    private final StringBuffer log = new StringBuffer();
    final String url;

    private Relay(Process process, Path work, String url) {
        this.process = process;
        this.work = work;
        this.url = url;
    }

    static Path binary() {
        String bin = System.getenv("RELAY_BIN");
        return bin != null && !bin.isEmpty() ? Path.of(bin) : Scenarios.DIR.resolve("../../target/debug/semaffore").normalize();
    }

    /** Start on a free port; only a relay whose port was taken after the probe is started again. */
    static Relay start(String flagsYaml) throws Exception {
        Exception last = null;
        for (int attempt = 0; attempt < START_ATTEMPTS; attempt++) {
            try {
                return startOnce(flagsYaml);
            } catch (RelayExited e) {
                if (!e.getMessage().contains(PORT_TAKEN)) {
                    throw e;
                }
                last = e;
            }
        }
        throw last;
    }

    private static final class RelayExited extends Exception {
        RelayExited(String message) {
            super(message);
        }
    }

    private static Relay startOnce(String flagsYaml) throws Exception {
        int[] ports = freePorts();
        int port = ports[0];
        int opsPort = ports[1];
        Path work = Files.createTempDirectory("ofrep-relay-");
        Path store = work.resolve("store");
        writeStore(store, flagsYaml);
        String bootstrap = Files.readString(Scenarios.DIR.resolve("../bootstrap.yaml"))
                .replace("address: \":1031\"", "address: \"127.0.0.1:" + port + "\"")
                .replace("address: \":2031\"", "address: \"127.0.0.1:" + opsPort + "\"")
                .replace("path: ./openfeature/provider_tests/store", "path: " + store)
                .replace("pollInterval: 1s", "pollInterval: 1h");
        Path cfg = work.resolve("bootstrap.yaml");
        Files.writeString(cfg, bootstrap);
        // the relay has no command line: the variable names the file. No variable of the suite overrides the file or
        // exports traces.
        ProcessBuilder builder = new ProcessBuilder(binary().toString()).redirectErrorStream(true);
        builder.environment().keySet().removeIf(name -> name.startsWith("SEMAPHORE_") || name.startsWith("OTEL_"));
        builder.environment().put("SEMAPHORE_CONFIG", cfg.toString());
        Process process = builder.start();
        Relay relay = new Relay(process, work, "http://127.0.0.1:" + port);
        Thread reader = new Thread(() -> {
            try (BufferedReader in = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = in.readLine()) != null) {
                    relay.log.append(line).append('\n');
                }
            } catch (IOException e) {
                relay.log.append("log reader: ").append(e).append('\n');
            }
        });
        reader.setDaemon(true);
        reader.start();

        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(READY_TIMEOUT_MS);
        while (true) {
            if (!process.isAlive()) {
                // the reader ends with the output; what the relay said last may not be in the log before that
                reader.join();
                relay.cleanup();
                throw new RelayExited("relay exited (" + process.exitValue() + "): " + relay.log);
            }
            // /readyz (served by the ops listener) answers for this process only once it logged the addresses it listens
            // on (another process may hold the port this one failed to bind), and it is still running
            String logged = relay.log.toString();
            if (logged.contains("\"address\":\"127.0.0.1:" + port + "\"")
                    && logged.contains("\"address\":\"127.0.0.1:" + opsPort + "\"")
                    && ready(client, "http://127.0.0.1:" + opsPort) && process.isAlive()) {
                return relay;
            }
            if (System.nanoTime() > deadline) {
                process.destroyForcibly().waitFor();
                relay.cleanup();
                throw new IllegalStateException("relay at " + relay.url + " not ready: " + relay.log);
            }
            Thread.sleep(POLL_MS);
        }
    }

    // Both sockets are held until both ports are known: a port given back before the next one is asked for can be
    // handed out again.
    private static int[] freePorts() throws IOException {
        try (ServerSocket first = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress());
                ServerSocket second = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
            return new int[] {first.getLocalPort(), second.getLocalPort()};
        }
    }

    private static boolean ready(HttpClient client, String url) {
        try {
            HttpResponse<Void> res = client.send(HttpRequest.newBuilder(URI.create(url + "/readyz"))
                    .timeout(Duration.ofSeconds(2)).build(), HttpResponse.BodyHandlers.discarding());
            return res.statusCode() == 200;
        } catch (IOException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void put(Path store, String key, String content) throws Exception {
        Path target = store.resolve(key);
        Files.createDirectories(target.getParent());
        Files.writeString(target, content);
    }

    /** The flag file first, the flag set file after it: the relay finds the flag set file and the file it names. */
    private static void writeStore(Path store, String flagsYaml) throws Exception {
        put(store, "flags/integration.yaml", flagsYaml);
        put(store, "flagsets/integration.yaml", "name: integration\napiKeys: [" + Scenarios.API_KEY + "]\n"
                + "flags:\n  - {key: flags/integration.yaml}\n");
    }

    private void cleanup() throws IOException {
        try (var paths = Files.walk(work)) {
            paths.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        }
    }

    /** SIGTERM, then a kill after the bound; a relay that had to be killed fails the suite. */
    @Override
    public void close() throws Exception {
        boolean killed = false;
        if (process.isAlive()) {
            process.destroy();
            if (!process.waitFor(STOP_TIMEOUT_S, TimeUnit.SECONDS)) {
                process.destroyForcibly().waitFor();
                killed = true;
            }
        }
        cleanup();
        if (killed) {
            throw new IllegalStateException("the relay at " + url + " did not exit " + STOP_TIMEOUT_S
                    + " s after SIGTERM and was killed: " + log);
        }
    }
}
