package pt.tecnico.blockchainist.node;

import pt.tecnico.blockchainist.node.domain.NodeState;
import pt.tecnico.blockchainist.contract.CreateWalletRequest;
import pt.tecnico.blockchainist.contract.CreateWalletResponse;
import pt.tecnico.blockchainist.contract.DeleteWalletRequest;
import pt.tecnico.blockchainist.contract.DeleteWalletResponse;
import pt.tecnico.blockchainist.contract.TransferRequest;
import pt.tecnico.blockchainist.contract.TransferResponse;
import pt.tecnico.blockchainist.contract.ReadBalanceRequest;
import pt.tecnico.blockchainist.contract.ReadBalanceResponse;
import pt.tecnico.blockchainist.contract.GetBlockchainStateRequest;
import pt.tecnico.blockchainist.contract.GetBlockchainStateResponse;
import pt.tecnico.blockchainist.contract.NodeServiceGrpc;

import io.grpc.stub.StreamObserver;

public class NodeServiceImpl extends NodeServiceGrpc.NodeServiceImplBase {

    private NodeState nodeState = new NodeState();
    private boolean debug;

    public NodeServiceImpl(boolean debug) {
        if(debug) {
            this.debug = true;
            System.out.println("Debug mode enabled");
        }
    }


    @Override
    public void createWallet(CreateWalletRequest request, StreamObserver<CreateWalletResponse> responseObserver) {
        if(debug) {
            System.out.println("Create wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());
        }
        String userId = request.getUserId();
        String walletId = request.getWalletId();

        try {
            nodeState.createWallet(userId, walletId);
        } catch (IllegalArgumentException e) {
            // Imprimir no stderr apenas se tiver debug ou sempre ?
            if (debug) {
                System.err.println("Failed to create wallet: " + e.getMessage());
            }
        }
        CreateWalletResponse response = CreateWalletResponse.newBuilder().build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void deleteWallet(DeleteWalletRequest request, StreamObserver<DeleteWalletResponse> responseObserver) {
        if(debug) {
            System.out.println("Delete wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());
        }
        String userId = request.getUserId();
        String walletId = request.getWalletId();

        try {
            nodeState.deleteWallet(userId, walletId);
        } catch (IllegalArgumentException e) {
            if (debug) {
                System.err.println("Failed to delete wallet: " + e.getMessage());
            }
        }
        DeleteWalletResponse response = DeleteWalletResponse.newBuilder().build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void transfer(TransferRequest request, StreamObserver<TransferResponse> responseObserver) {
        if(debug) {
            System.out.println("Transfer requested: srcUserId=" + request.getSrcUserId() + ", srcWalletId=" + request.getSrcWalletId() + ", dstWalletId=" + request.getDstWalletId() + ", amount=" + request.getValue());
        }
        String srcUserId = request.getSrcUserId();
        String srcWalletId = request.getSrcWalletId();
        String dstWalletId = request.getDstWalletId();
        Long amount = request.getValue();

        try {
            nodeState.transfer(srcUserId, srcWalletId, dstWalletId, amount);
        } catch (IllegalArgumentException e) {
            if (debug) {
                System.err.println("Failed to transfer: " + e.getMessage());
            }
        }
        TransferResponse response = TransferResponse.newBuilder().build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void readBalance(ReadBalanceRequest request, StreamObserver<ReadBalanceResponse> responseObserver) {
        if(debug) {
            System.out.println("Read balance requested: walletId=" + request.getWalletId());
        }
        String walletId = request.getWalletId();
        Long balance = 0L;

        try {
            balance = nodeState.readBalance(walletId);
        } catch (IllegalArgumentException e) {
            if (debug) {
                System.err.println("Failed to read balance: " + e.getMessage());
            }
        }
        ReadBalanceResponse response = ReadBalanceResponse.newBuilder().setBalance(balance).build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void getBlockchainState(GetBlockchainStateRequest request, StreamObserver<GetBlockchainStateResponse> responseObserver) {
        GetBlockchainStateResponse response = GetBlockchainStateResponse.newBuilder().addAllTransactions(nodeState.getBlockchainState()).build();
        if (debug) {
            System.out.println("Blockchain state requested");
        }
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}