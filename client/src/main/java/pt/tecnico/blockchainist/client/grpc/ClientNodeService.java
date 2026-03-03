package pt.tecnico.blockchainist.client.grpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import pt.tecnico.blockchainist.contract.CreateWalletRequest;
import pt.tecnico.blockchainist.contract.CreateWalletResponse;
import pt.tecnico.blockchainist.contract.DeleteWalletRequest;
import pt.tecnico.blockchainist.contract.DeleteWalletResponse;
import pt.tecnico.blockchainist.contract.GetBlockchainStateRequest;
import pt.tecnico.blockchainist.contract.GetBlockchainStateResponse;
import pt.tecnico.blockchainist.contract.NodeServiceGrpc;
import pt.tecnico.blockchainist.contract.ReadBalanceRequest;
import pt.tecnico.blockchainist.contract.ReadBalanceResponse;
import pt.tecnico.blockchainist.contract.TransferRequest;
import pt.tecnico.blockchainist.contract.TransferResponse;

public class ClientNodeService {

    // public ClientNodeService(String host, int port, String organization) {
    //     
    // }

    private static boolean debug;
    private final ManagedChannel channel;
    final private NodeServiceGrpc.NodeServiceBlockingStub stub;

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
        debug("Create wallet requested: userId=" + userId + ", walletId=" + walletId);
        CreateWalletRequest request = CreateWalletRequest.newBuilder().setUserId(userId).setWalletId(walletId).build();
        return stub.createWallet(request);
    }

    public DeleteWalletResponse deleteWallet(String userId, String walletId, int nodeDelay) {
        debug("Delete wallet requested: userId=" + userId + ", walletId=" + walletId);
        DeleteWalletRequest request = DeleteWalletRequest.newBuilder().setUserId(userId).setWalletId(walletId).build();
        return stub.deleteWallet(request);
    }

    public TransferResponse transfer(String srcUserId, String srcWalletId, String dstWalletId, long amount, int nodeDelay) {
        debug("Transfer requested: srcUserId=" + srcUserId + ", srcWalletId=" + srcWalletId + ", dstWalletId=" + dstWalletId + ", amount=" + amount);
        TransferRequest request = TransferRequest.newBuilder().setSrcUserId(srcUserId).setSrcWalletId(srcWalletId)
        .setDstWalletId(dstWalletId).setValue(amount).build();
        return stub.transfer(request);
    }

    public ReadBalanceResponse readBalance(String walletId, int nodeDelay) {
        debug("Read balance requested: walletId=" + walletId);
        ReadBalanceRequest request = ReadBalanceRequest.newBuilder().setWalletId(walletId).build();
        return stub.readBalance(request);
    }

    public GetBlockchainStateResponse getBlockchainState() {
        debug("Blockchain state requested");
        GetBlockchainStateRequest request = GetBlockchainStateRequest.newBuilder().build();
        return stub.getBlockchainState(request);
    }

    public void shutdown() {
        channel.shutdown();
    }

}
