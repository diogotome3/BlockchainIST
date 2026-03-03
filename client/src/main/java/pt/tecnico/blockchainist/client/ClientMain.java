package pt.tecnico.blockchainist.client;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import pt.tecnico.blockchainist.client.grpc.ClientNodeService;

public class ClientMain {

    /** Set flag to true to print debug messages. 
	 * The flag can be set using the -Ddebug command line option. */
	// private static final boolean DEBUG_FLAG = (System.getProperty("debug") != null);

    // Instead of the method provided above, the code combines it and can also find "-debug" in the arguments and activates the debug flag

    public static void main(String[] args) {

        System.out.println(ClientMain.class.getSimpleName());

        // check arguments
        if (args.length < 1) {
            System.err.println("Argument(s) missing!");
            printUsage();
            return;
        }

        // Search for "-debug" 
        List<String> argsList = Arrays.asList(args);
        boolean debugFlag = argsList.contains("-debug") || (System.getProperty("debug") != null);;
    
        // parse arguments
        ArrayList<ClientNodeService> nodes = new ArrayList<>(args.length);
        for (String arg : args) {

            // finds debug arg somewhere and does not try to parse host:port
            if (arg.equals("-debug")) {
                continue; 
            }

            String[] split = arg.split(":");
            if (split.length != 2) {   
                System.err.println("Invalid argument: " + arg);
                printUsage();
                return;
            }
            String host = split[0];
            int port = -1;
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

            nodes.add(new ClientNodeService(host, port, debugFlag));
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
