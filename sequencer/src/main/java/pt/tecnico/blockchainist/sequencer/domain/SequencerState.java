package pt.tecnico.blockchainist.sequencer.domain;

import java.util.ArrayList;
import java.util.List;
import pt.tecnico.blockchainist.contract.Transaction;

public class SequencerState {

    private final List<Transaction> transactions = new ArrayList<>();
    private int nextSequenceNumber = 1;

    // Adiciona a transacção e atribui número de sequência atomicamente
    // Notifica threads que estejam à espera em getTransaction()
    public synchronized int broadcast(Transaction transaction) {
        transactions.add(transaction);
        int sequenceNumber = nextSequenceNumber++;
        return sequenceNumber;
    }

    // Devolve a transacção no número dado.
    // Para A.2: se não existir ainda, erro (nunca acontece com o fluxo actual)
    // Para B.1: quando existir wait(), bloqueia até estar disponível
    public synchronized Transaction getTransaction(int seqNum) {
        if (seqNum < 1 || seqNum > transactions.size()) {
            throw new IllegalArgumentException("Invalid sequence number: " + seqNum);
        }
        return transactions.get(seqNum - 1);
    }

    public synchronized int getTransactionCount() {
        return transactions.size();
    }
    
}
