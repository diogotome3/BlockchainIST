package pt.tecnico.blockchainist.node;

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
import pt.tecnico.blockchainist.node.domain.NodeState;

public class NodeServiceImpl extends NodeServiceGrpc.NodeServiceImplBase {

    private NodeState nodeState = new NodeState();
    private static boolean debug;

    public NodeServiceImpl(boolean debug) {
        if (debug) {
            NodeServiceImpl.debug = true;
            System.out.println("Debug mode enabled");
        }
    }

    /** Helper method to print debug messages. */
	private static void debug(String debugMessage) {
		if (debug)
			System.err.println(debugMessage);
	}

    @Override
    public void createWallet(CreateWalletRequest request, StreamObserver<CreateWalletResponse> responseObserver) {
        debug("Create wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());
        String userId = request.getUserId();
        String walletId = request.getWalletId();
 
        try {
            nodeState.createWallet(userId, walletId);

            CreateWalletResponse response = CreateWalletResponse.newBuilder().build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (IllegalArgumentException e) {
            System.err.println("Failed to create wallet: " + e.getMessage());

            // Send gRPC error to client
            responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void deleteWallet(DeleteWalletRequest request, StreamObserver<DeleteWalletResponse> responseObserver) {
        debug("Delete wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());
        String userId = request.getUserId();
        String walletId = request.getWalletId();

        try {
            nodeState.deleteWallet(userId, walletId);

            DeleteWalletResponse response = DeleteWalletResponse.newBuilder().build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
            
        } catch (IllegalArgumentException e) {
            System.err.println("Failed to delete wallet: " + e.getMessage());

            // Send gRPC error to client
            responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void transfer(TransferRequest request, StreamObserver<TransferResponse> responseObserver) {
        debug("Transfer requested: srcUserId=" + request.getSrcUserId() + ", srcWalletId=" + request.getSrcWalletId() 
        + ", dstWalletId=" + request.getDstWalletId() + ", amount=" + request.getValue());

        String srcUserId = request.getSrcUserId();
        String srcWalletId = request.getSrcWalletId();
        String dstWalletId = request.getDstWalletId();
        Long amount = request.getValue();

        try {
            nodeState.transfer(srcUserId, srcWalletId, dstWalletId, amount);

            TransferResponse response = TransferResponse.newBuilder().build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (IllegalArgumentException e) {
            System.err.println("Failed to transfer: " + e.getMessage());

            // Send gRPC error to client
            responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void readBalance(ReadBalanceRequest request, StreamObserver<ReadBalanceResponse> responseObserver) {
        debug("Read balance requested: walletId=" + request.getWalletId());
        String walletId = request.getWalletId();
        Long balance = 0L;

        try {
            balance = nodeState.readBalance(walletId);

            ReadBalanceResponse response = ReadBalanceResponse.newBuilder().setBalance(balance).build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (IllegalArgumentException e) {
            System.err.println("Failed to read balance: " + e.getMessage());

            // Send gRPC error to client
            responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void getBlockchainState(GetBlockchainStateRequest request, StreamObserver<GetBlockchainStateResponse> responseObserver) {
        GetBlockchainStateResponse response = GetBlockchainStateResponse.newBuilder().addAllTransactions(nodeState.getBlockchainState()).build();
        debug("Blockchain state requested");
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}