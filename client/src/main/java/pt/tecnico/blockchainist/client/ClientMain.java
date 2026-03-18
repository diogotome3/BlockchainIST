package pt.tecnico.blockchainist.client;

import java.util.ArrayList;

import pt.tecnico.blockchainist.client.grpc.ClientNodeService;

public class ClientMain {

	private static final boolean DEBUG_FLAG = (System.getProperty("debug") != null);

    public static void main(String[] args) {

        System.out.println(ClientMain.class.getSimpleName());

        // check arguments
        if (args.length < 1) {
            System.err.println("Argument(s) missing!");
            printUsage();
            return;
        }
    
        // parse arguments
        ArrayList<ClientNodeService> nodes = new ArrayList<>(args.length);
        for (String arg : args) {

            String[] split = arg.split(":");
            if (split.length != 3) {
                System.err.println("Invalid argument: " + arg);
                printUsage();
                return;
            }
            String host = split[0];
            int port = -1;
            String organization = split[2];
            try {
                port = Integer.parseInt(split[1]);
            } catch (NumberFormatException e) {
                System.err.println("Invalid port (" + split[1] + ") in argument: " + arg);
                printUsage();
                return;
            }
            if (port > 65535 || port < 0) {
                System.err.println("Port number out of range (0-65535): " + port);
                printUsage();
                return;
            }

            nodes.add(new ClientNodeService(host, port, DEBUG_FLAG));
        }

        // no valid nodes
        if (nodes.isEmpty()) {
            System.err.println("No valid nodes");
            printUsage();
            return;
        }

        // Register shutdown hook to cleanly close gRPC channels on Ctrl+C
        final boolean[] shutdownDone = { false };
        Runnable shutdownAction = () -> {
            synchronized (shutdownDone) {
                if (shutdownDone[0]) {
                    return;
                }
                shutdownDone[0] = true;
            }
            System.err.println("Shutting down client...");
            for (ClientNodeService svc : nodes) {
                try {
                    svc.shutdown();
                } catch (Exception e) {
                    System.err.println("Error shutting down node service: " + e.getMessage());
                }
            }
        };

        Runtime.getRuntime().addShutdownHook(new Thread(shutdownAction, "client-shutdown-hook"));

        CommandProcessor processor = new CommandProcessor(nodes);
        processor.userInputLoop();
    }

    private static void printUsage() {
        System.err.println("Usage: mvn exec:java [-Ddebug=true] [-Dexec.args=\"<host>:<port>:<organization> [<host>:<port>:<organization> ...]\"]");
    }
}
