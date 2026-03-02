package pt.tecnico.blockchainist.client.grpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import pt.tecnico.blockchainist.contract.CreateWalletResponse;
import pt.tecnico.blockchainist.contract.DeleteWalletResponse;
import pt.tecnico.blockchainist.contract.GetBlockchainStateResponse;
import pt.tecnico.blockchainist.contract.NodeServiceGrpc;
import pt.tecnico.blockchainist.contract.ReadBalanceResponse;
import pt.tecnico.blockchainist.contract.TransferResponse;

public class ClientNodeService {

    // public ClientNodeService(String host, int port, String organization) {
    //     // TODO: create channel/stub
    // }

    private static boolean debug;
    private final ManagedChannel channel;
    private NodeServiceGrpc.NodeServiceBlockingStub stub;

    public ClientNodeService(String host, int port, boolean debug) {
        if (debug) {
            ClientNodeService.debug = true;
            System.out.println("Debug mode enabled");
        }
        this.channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
        this.stub = NodeServiceGrpc.newBlockingStub(channel);
        debug("ClientNodeService initialized with host: " + host + ", port: " + port);
    }

	private static void debug(String debugMessage) {
		if (debug)
			System.err.println(debugMessage);
	}

    public CreateWalletResponse createWallet(String userId, String walletId, int nodeDelay) {
        // Criar CreateWalletRequest e usar o stub.createWallet(request)
        return null;
    }

    public DeleteWalletResponse deleteWallet(String userId, String walletId, int nodeDelay) {
        return null;
    }

    public TransferResponse transfer(String srcUserId, String srcWalletId, String dstWalletId, long amount, int nodeDelay) {
        return null;
    }

    public ReadBalanceResponse readBalance(String walletId, int nodeDelay) {
        return null;
    }

    public GetBlockchainStateResponse getBlockchainState(int nodeDelay) {
        return null;
    }

    public void shutdown() {
        channel.shutdown();
    }

}
