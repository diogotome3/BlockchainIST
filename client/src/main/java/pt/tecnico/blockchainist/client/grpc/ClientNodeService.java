package pt.tecnico.blockchainist.client.grpc;

import java.util.concurrent.TimeUnit;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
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
    private final NodeServiceGrpc.NodeServiceBlockingStub blockingStub;
    private final NodeServiceGrpc.NodeServiceStub asyncStub;

    private static final int DEFAULT_TIMEOUT = 10;

    public ClientNodeService(String host, int port, boolean debug) {
        if (debug) {
            ClientNodeService.debug = true;
            System.err.println("Debug mode enabled");
        }
        this.channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
        this.blockingStub = NodeServiceGrpc.newBlockingStub(channel);
        this.asyncStub = NodeServiceGrpc.newStub(channel);
        debug("ClientNodeService initialized with host: " + host + ", port: " + port);
    }

	private static void debug(String debugMessage) {
		if (debug)
			System.err.println(debugMessage);   
	}

    // Metadata key for delay
    private static final Metadata.Key<String> DELAY_SECONDS_KEY = Metadata.Key.of("delay-seconds", Metadata.ASCII_STRING_MARSHALLER);

    // Each call gets a new stub wrapper so different calls can have different delays
    private NodeServiceGrpc.NodeServiceBlockingStub blockingStubWithDelay(int delaySeconds) {
        Metadata metadata = new Metadata();
        metadata.put(DELAY_SECONDS_KEY, String.valueOf(delaySeconds));
        return blockingStub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata));
    }

    private NodeServiceGrpc.NodeServiceStub asyncStubWithDelay(int delaySeconds) {
        Metadata metadata = new Metadata();
        metadata.put(DELAY_SECONDS_KEY, String.valueOf(delaySeconds));
        return asyncStub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata));
    }

    private NodeServiceGrpc.NodeServiceBlockingStub blockingStubWithDelayAndDeadline(int delaySeconds, int timeout) {
        return blockingStubWithDelay(delaySeconds).withDeadlineAfter(timeout, TimeUnit.SECONDS);
    } 

    public CreateWalletResponse createWallet(CreateWalletRequest request, int nodeDelay) {
        debug("Create wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());
        return blockingStubWithDelayAndDeadline(nodeDelay, DEFAULT_TIMEOUT).createWallet(request);
    }

    public DeleteWalletResponse deleteWallet(DeleteWalletRequest request, int nodeDelay) {
        debug("Delete wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());
        return blockingStubWithDelayAndDeadline(nodeDelay, DEFAULT_TIMEOUT).deleteWallet(request);
    }

    public TransferResponse transfer(TransferRequest request, int nodeDelay) {
        debug("Transfer requested: srcUserId=" + request.getSrcUserId() + ", srcWalletId=" + request.getSrcWalletId()
            + ", dstWalletId=" + request.getDstWalletId() + ", amount=" + request.getValue());
        return blockingStubWithDelayAndDeadline(nodeDelay, DEFAULT_TIMEOUT).transfer(request);
    }

    // Async (non-blocking) methods
    public void createWalletAsync(CreateWalletRequest request, int nodeDelay, StreamObserver<CreateWalletResponse> responseObserver) {
        debug("Create wallet requested (async): userId=" + request.getUserId() + ", walletId=" + request.getWalletId());
        asyncStubWithDelay(nodeDelay).createWallet(request, responseObserver);
    }

    public void deleteWalletAsync(DeleteWalletRequest request, int nodeDelay, StreamObserver<DeleteWalletResponse> responseObserver) {
        debug("Delete wallet requested (async): userId=" + request.getUserId() + ", walletId=" + request.getWalletId());
        asyncStubWithDelay(nodeDelay).deleteWallet(request, responseObserver);
    }

    public void transferAsync(TransferRequest request, int nodeDelay, StreamObserver<TransferResponse> responseObserver) {
        debug("Transfer requested (async): srcUserId=" + request.getSrcUserId() + ", srcWalletId=" + request.getSrcWalletId() + ", dstWalletId=" + request.getDstWalletId() + ", amount=" + request.getValue());
        asyncStubWithDelay(nodeDelay).transfer(request, responseObserver);
    }

    public ReadBalanceResponse readBalance(String walletId, int nodeDelay) {
        debug("Read balance requested: walletId=" + walletId);

        ReadBalanceRequest request = ReadBalanceRequest.newBuilder().setWalletId(walletId).build();
        return blockingStubWithDelay(nodeDelay).readBalance(request);
    }

    public GetBlockchainStateResponse getBlockchainState() {
        debug("Blockchain state requested");
        GetBlockchainStateRequest request = GetBlockchainStateRequest.newBuilder().build();
        return blockingStub.getBlockchainState(request);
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
