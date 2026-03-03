package pt.tecnico.blockchainist.node;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import io.grpc.BindableService;
import io.grpc.Server;
import io.grpc.ServerBuilder;

public class NodeMain {

    /** Set flag to true to print debug messages. 
	 * The flag can be set using the -Ddebug command line option. */
	//private static final boolean DEBUG_FLAG = (System.getProperty("debug") != null);

    // Instead of the method provided above, the code combines it and can also find "-debug" in the arguments and activates the debug flag


    public static void main(String[] args) {
        
        System.out.println(NodeMain.class.getSimpleName());

        // Search for "debug"
        List<String> argsList = new ArrayList<>(Arrays.asList(args));
        boolean debugFlag = argsList.remove("-debug") || (System.getProperty("debug") != null);

        // check arguments
        if (args.length < 3) {
            System.err.println("Argument(s) missing!");
            printUsage();
            return;
        }

        int port;
        String organization;
        String sequencerHost;
        int sequencerPort;

        // parse arguments
        try {
            port = Integer.parseInt(argsList.get(0));
        } catch (NumberFormatException e) {
            System.err.println("Invalid port (" + argsList.get(0) + ")");
            printUsage();
            return;
        }
        if (port > 65535 || port < 0) {
            System.err.println("Port number out of range (0-65535): " + port);
            printUsage();
            return;
        }
        organization = argsList.get(1);

        // Sequencer que ainda não existe:
        String[] split = argsList.get(2).split(":");
        if (split.length != 2) {
            System.err.println("Invalid sequencer address (" + argsList.get(2) + ")");
            printUsage();
            return;
        }
        sequencerHost = split[0];
        try {
            sequencerPort = Integer.parseInt(split[1]);
        } catch (NumberFormatException e) {
            System.err.println("Invalid sequencer port (" + split[1] + ")");
            printUsage();
            return;
        }
        if (sequencerPort > 65535 || sequencerPort < 0) {
            System.err.println("Sequencer port number out of range (0-65535): " + sequencerPort);
            printUsage();
            return;
        }

        // Create and start gRPC server
        BindableService nodeService = new NodeServiceImpl(debugFlag);
        Server server = ServerBuilder.forPort(port).addService(nodeService).build();
        try{
            server.start();
            System.out.println("Node server started, listening on port " + port);
            server.awaitTermination();
        } catch (Exception e) {
            System.err.println("Failed to start node server: " + e.getMessage());
        }
    }

    
    private static void printUsage() {
        System.err.println("Usage: mvn exec:java [-Ddebug=true] -Dexec.args=\"[-debug] <port> <organization> <sequencerHost:sequencerPort>\"");
    }
}
