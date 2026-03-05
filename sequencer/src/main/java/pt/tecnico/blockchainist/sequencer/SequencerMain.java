package pt.tecnico.blockchainist.sequencer;

import io.grpc.BindableService;
import io.grpc.Server;
import io.grpc.ServerBuilder;

public class SequencerMain {

    /** Set flag to true to print debug messages.
     * The flag can be set using the -Ddebug command line option. */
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

        // Create and start gRPC server
        BindableService sequencerService = new SequencerServiceImpl(DEBUG_FLAG);
        Server server = ServerBuilder.forPort(port).addService(sequencerService).build();
        try {
            server.start();
            System.out.println("Sequencer server started, listening on port " + port);
            server.awaitTermination();
        } catch (Exception e) {
            System.err.println("Failed to start sequencer server: " + e.getMessage());
        }
    }

    private static void printUsage() {
        System.err.println("Usage: mvn exec:java [-Ddebug=true] -Dexec.args=\"<port>\"");
    }
}
