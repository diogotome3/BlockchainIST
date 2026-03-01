package pt.tecnico.blockchainist.node;

import java.util.List;
import java.util.ArrayList;
import io.grpc.BindableService;
import io.grpc.Server;
import io.grpc.ServerBuilder;

public class NodeMain {
    public static void main(String[] args) {
        
        System.out.println(NodeMain.class.getSimpleName());

        boolean debug = false;
        List<String> argsWithoutDebug = new ArrayList<>();

        // Check for debug flag
        for (String arg : args) {
            if (arg.equals("-debug")) {
                debug = true;
            } else {
                argsWithoutDebug.add(arg);
            }
        }

        // check arguments
        if (argsWithoutDebug.size() < 3) {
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
            port = Integer.parseInt(argsWithoutDebug.get(0));
        } catch (NumberFormatException e) {
            System.err.println("Invalid port (" + argsWithoutDebug.get(0) + ")");
            printUsage();
            return;
        }
        if (port > 65535 || port < 0) {
            System.err.println("Port number out of range (0-65535): " + port);
            printUsage();
            return;
        }
        organization = argsWithoutDebug.get(1);

        // Sequencer que ainda não existe:
        String[] split = argsWithoutDebug.get(2).split(":");
        if (split.length != 2) {
            System.err.println("Invalid sequencer address (" + argsWithoutDebug.get(2) + ")");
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
        BindableService nodeService = new NodeServiceImpl(debug);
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
        System.err.println("Usage: mvn exec:java -Dexec.args=\"<port> <organization> <sequencerHost:sequencerPort> [-debug]\"");
    }
}
