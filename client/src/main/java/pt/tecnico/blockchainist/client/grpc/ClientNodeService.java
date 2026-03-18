package pt.tecnico.blockchainist.client.grpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import java.util.concurrent.TimeUnit;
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

    private static boolean debug;
    private final ManagedChannel channel;
    final private NodeServiceGrpc.NodeServiceBlockingStub stub;

    public ClientNodeService(String host, int port, boolean debug) {
        if (debug) {
            ClientNodeService.debug = true;
            System.err.println("Debug mode enabled");
        }
        this.channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
        this.stub = NodeServiceGrpc.newBlockingStub(channel);
        debug("ClientNodeService initialized with host: " + host + ", port: " + port);
    }

	private static void debug(String debugMessage) {
		if (debug)
			System.err.println(debugMessage);   
	}

    // Metadata key for delay
    private static final Metadata.Key<String> DELAY_SECONDS_KEY = Metadata.Key.of("delay-seconds", Metadata.ASCII_STRING_MARSHALLER);

    // Each call gets a new stub wrapper so different calls can have different delays
    private NodeServiceGrpc.NodeServiceBlockingStub stubWithDelay(int delaySeconds) {
        Metadata metadata = new Metadata();
        metadata.put(DELAY_SECONDS_KEY, String.valueOf(delaySeconds));
        return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata));
    }

    public CreateWalletResponse createWallet(String userId, String walletId, int nodeDelay) {
        debug("Create wallet requested: userId=" + userId + ", walletId=" + walletId);
        CreateWalletRequest request = CreateWalletRequest.newBuilder().setUserId(userId).setWalletId(walletId).build();
        return stubWithDelay(nodeDelay).createWallet(request);
    }

    public DeleteWalletResponse deleteWallet(String userId, String walletId, int nodeDelay) {
        debug("Delete wallet requested: userId=" + userId + ", walletId=" + walletId);
        DeleteWalletRequest request = DeleteWalletRequest.newBuilder().setUserId(userId).setWalletId(walletId).build();
        return stubWithDelay(nodeDelay).deleteWallet(request);
    }

    public TransferResponse transfer(String srcUserId, String srcWalletId, String dstWalletId, long amount, int nodeDelay) {
        debug("Transfer requested: srcUserId=" + srcUserId + ", srcWalletId=" + srcWalletId + ", dstWalletId=" + dstWalletId + ", amount=" + amount);
        TransferRequest request = TransferRequest.newBuilder().setSrcUserId(srcUserId).setSrcWalletId(srcWalletId)
        .setDstWalletId(dstWalletId).setValue(amount).build();
        return stubWithDelay(nodeDelay).transfer(request);
    }

    public ReadBalanceResponse readBalance(String walletId, int nodeDelay) {
        debug("Read balance requested: walletId=" + walletId);
        ReadBalanceRequest request = ReadBalanceRequest.newBuilder().setWalletId(walletId).build();
        return stubWithDelay(nodeDelay).readBalance(request);
    }

    public GetBlockchainStateResponse getBlockchainState() {
        debug("Blockchain state requested");
        GetBlockchainStateRequest request = GetBlockchainStateRequest.newBuilder().build();
        return stub.getBlockchainState(request);
    }

    public void shutdown() {
        channel.shutdown();
        try {
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            channel.shutdownNow();
        }
    }

}
