package pt.tecnico.blockchainist.node;

import java.util.concurrent.TimeUnit;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import pt.tecnico.blockchainist.node.domain.NodeState;
import pt.tecnico.blockchainist.node.grpc.NodeSequencerService;

public class NodeMain {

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

        // Create NodeState with org
        NodeState nodeState = new NodeState(organization);
        
        // Create connection to Sequencer
        NodeSequencerService sequencerService = new NodeSequencerService(sequencerHost, sequencerPort, nodeState, DEBUG_FLAG);

        // Pass sequencerService inside of NodeServiceImpl
        NodeServiceImpl nodeService = new NodeServiceImpl(sequencerService, nodeState, DEBUG_FLAG);
        
        // Start gRPC node server with delay
        Server server = ServerBuilder.forPort(port).addService(nodeService).intercept(new DelayInterceptor()).build();

        final boolean[] shutdownDone = { false };
        Runnable shutdownAction = () -> {
            synchronized (shutdownDone) {
                if (shutdownDone[0]) {
                    return;
                }
                shutdownDone[0] = true;
            }
            nodeService.shutdown();
            sequencerService.shutdown();
            server.shutdownNow();
            try {
                if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                    System.err.println("Forcing node server shutdown...");
                    server.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                server.shutdownNow();
            } finally {
                System.err.println("Node server shutting down");
            }
        };

        Runtime.getRuntime().addShutdownHook(new Thread(shutdownAction, "node-shutdown-hook"));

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
