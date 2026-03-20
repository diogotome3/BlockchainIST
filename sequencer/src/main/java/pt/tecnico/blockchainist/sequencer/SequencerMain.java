package pt.tecnico.blockchainist.sequencer;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.util.concurrent.TimeUnit;

public class SequencerMain {

    private static final boolean DEBUG_FLAG = (System.getProperty("debug") != null);

    public static void main(String[] args) {

        System.out.println(SequencerMain.class.getSimpleName());

        // check arguments
        if (args.length < 1) {
            System.err.println("Argument(s) missing!");
            printUsage();
            return;
        }

        int port;
        int maxBlockSize = 4; // default
        int blockTimeout = 5; // default (seconds)
        try {
            port = Integer.parseInt(args[0]);
            if (args.length >= 2) {
                maxBlockSize = Integer.parseInt(args[1]);
            }
            if (args.length >= 3) {
                blockTimeout = Integer.parseInt(args[2]);
            }
        } catch (NumberFormatException e) {
            System.err.println("Invalid argument: " + e.getMessage());
            printUsage();
            return;
        }
        if (port > 65535 || port < 0) {
            System.err.println("Port number out of range (0-65535): " + port);
            printUsage();
            return;
        }
        if (maxBlockSize <= 0) {
            System.err.println("Max block size must be positive: " + maxBlockSize);
            printUsage();
            return;
        }
        if (blockTimeout <= 0) {
            System.err.println("Block timeout must be positive: " + blockTimeout);
            printUsage();
            return;
        }

        // Create and start gRPC server
        SequencerServiceImpl sequencerService = new SequencerServiceImpl(DEBUG_FLAG, maxBlockSize, blockTimeout);
        Server server = ServerBuilder.forPort(port).addService(sequencerService).build();

        final boolean[] shutdownDone = { false };
        Runnable shutdownAction = () -> {
            synchronized (shutdownDone) {
                if (shutdownDone[0]) {
                    return;
                }
                shutdownDone[0] = true;
            }
            server.shutdown();
            try {
                if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                    server.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                server.shutdownNow();
            } finally {
                System.err.println("Sequencer server shutting down");
                sequencerService.shutdown();
            }
        };

        Runtime.getRuntime().addShutdownHook(new Thread(shutdownAction, "sequencer-shutdown-hook"));

        try {
            server.start();
            System.out.println("Sequencer server started, listening on port " + port);
            System.out.println("Max block size: " + maxBlockSize);
            System.out.println("Block timeout: " + blockTimeout);
            server.awaitTermination();
        } catch (Exception e) {
            System.err.println("Failed to start sequencer server: " + e.getMessage());
        }
    }

    private static void printUsage() {
        System.err.println("Usage: mvn exec:java [-Ddebug=true] -Dexec.args=\"<port> [<max_block_size> <block_timeout>]\"");
    }
}
