package pt.tecnico.blockchainist.node;

import io.grpc.BindableService;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import pt.tecnico.blockchainist.node.grpc.NodeSequencerService;

public class NodeMain {

    /** Set flag to true to print debug messages. 
	 * The flag can be set using the -Ddebug command line option. */
	private static final boolean DEBUG_FLAG = (System.getProperty("debug") != null);

    public static void main(String[] args) {
        
        System.out.println(NodeMain.class.getSimpleName());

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
            port = Integer.parseInt(args[0]);
        } catch (NumberFormatException e) {
            System.err.println("Invalid port (" + args[0] + ")");
            printUsage();
            return;
        }
        if (port > 65535 || port < 0) {
            System.err.println("Port number out of range (0-65535): " + port);
            printUsage();
            return;
        }
        organization = args[1];

        String[] split = args[2].split(":");
        if (split.length != 2) {
            System.err.println("Invalid sequencer address (" + args[2] + ")");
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

        // Create connection to Sequencer
        NodeSequencerService sequencerService = new NodeSequencerService(sequencerHost, sequencerPort, DEBUG_FLAG);

        // Pass sequencerService inside of NodeServiceImpl
        BindableService nodeService = new NodeServiceImpl(sequencerService, DEBUG_FLAG);
        
        // Start gRPC node server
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
        System.err.println("Usage: mvn exec:java [-Ddebug=true] -Dexec.args=\"<port> <organization> <sequencerHost:sequencerPort>\"");
    }
}
