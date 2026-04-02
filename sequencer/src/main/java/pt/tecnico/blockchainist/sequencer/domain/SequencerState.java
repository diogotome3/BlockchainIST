package pt.tecnico.blockchainist.sequencer.domain;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import pt.tecnico.blockchainist.contract.Block;
import pt.tecnico.blockchainist.contract.SignedTransaction;

public class SequencerState {

    private List<Block> blocks = new ArrayList<>();
    private List<SignedTransaction> pendingTransactions = new ArrayList<>();

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "sequencer-timer");
        t.setDaemon(true);
        return t;
    });
    private ScheduledFuture<?> timeoutFuture = null;

    private int maxBlockSize;
    private int blockTimeout;

    public SequencerState(int maxBlockSize, int blockTimeout) {
        this.maxBlockSize = maxBlockSize;
        this.blockTimeout = blockTimeout;
    }

    public synchronized void broadcast(SignedTransaction signedTransaction) {
        // Ignore duplicate transactions not already executed by the nodes
        if (pendingTransactions.contains(signedTransaction)){
            return;
        }
        pendingTransactions.add(signedTransaction);
        if (pendingTransactions.size() == 1) {
            // start timeout when the first transaction for a new block arrives
            scheduleTimeout();
        }
        if (pendingTransactions.size() >= maxBlockSize) {
            cancelTimeout();
            closeBlock();
        }
    }

    public synchronized void closeBlock() {
        int blockNumber = blocks.size() + 1;
        Block block = Block.newBuilder()
                .setBlockNumber(blockNumber)
                .addAllTransactions(pendingTransactions.stream().map(SignedTransaction::getTransaction).toList())
                .build();
        blocks.add(block);
        pendingTransactions.clear();
        notifyAll();
    }

    public synchronized Block deliverBlock(int blockNum) {
        while (blockNum > blocks.size()) {
            try {
                wait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Thread interrupted while waiting for block to be closed", e);
            }
        }
        return blocks.get(blockNum - 1);
    }

    private synchronized void scheduleTimeout() {
        cancelTimeout();
        timeoutFuture = scheduler.schedule(() -> {
            try {
                closeBlock();
            } catch (Throwable t) {
                System.err.println("Sequencer timer task failed: " + t.getMessage());
                t.printStackTrace(System.err);
            }
        }, blockTimeout, TimeUnit.SECONDS);
    }

    private synchronized void cancelTimeout() {
        if (timeoutFuture != null && !timeoutFuture.isDone()) {
            timeoutFuture.cancel(false);
        }
        timeoutFuture = null;
    }


    public void shutdownScheduler() {
        cancelTimeout();
        scheduler.shutdownNow();
    }
}
