package pt.tecnico.blockchainist.client;

import java.util.ArrayList;

import pt.tecnico.blockchainist.client.grpc.ClientNodeService;

public class ClientMain {

    /** Set flag to true to print debug messages. 
	 * The flag can be set using the -Ddebug command line option. */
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

        CommandProcessor processor = new CommandProcessor(nodes);
        processor.userInputLoop();
    }

    private static void printUsage() {
        System.err.println("Usage: mvn exec:java [-Ddebug=true] [-Dexec.args=\"<host>:<port>:<organization> [<host>:<port>:<organization> ...]\"]");
    }
}
