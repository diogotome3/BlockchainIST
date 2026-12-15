# BlockchainIST

A permissioned, replicated **blockchain ledger** for transferring digital coins between wallets, built in **Java 17** with **gRPC** and **Protocol Buffers**.

Many replica nodes, run by different organizations, keep a full copy of the wallet state. A central **sequencer** puts every transaction into one global order and groups transactions into **digitally signed blocks**. Clients sign every operation with their own RSA key. Transfers inside one organization use **optimistic execution with causal dependency tracking**, so they get answered at once instead of waiting for the next block.

![Java](https://img.shields.io/badge/Java-17-orange?logo=openjdk)
![gRPC](https://img.shields.io/badge/gRPC-1.70-blue?logo=google)
![Protobuf](https://img.shields.io/badge/Protocol%20Buffers-3.25-lightgrey)
![Maven](https://img.shields.io/badge/Maven-multi--module-C71A36?logo=apachemaven)

---

## Table of contents

- [Features](#features)
- [Architecture](#architecture)
- [How it works](#how-it-works)
- [gRPC API](#grpc-api)
- [Project structure](#project-structure)
- [Getting started](#getting-started)
- [Client commands](#client-commands)
- [Testing](#testing)
- [Cryptographic keys](#cryptographic-keys)
- [Authors](#authors)

---

## Features

- **Replicated state machine**: every node applies the same blocks in the same order, so all replicas end up with the same state.
- **Total order through a sequencer**: write operations are broadcast to the sequencer, which numbers them and groups them into blocks.
- **Block-based dissemination**: a block closes when it reaches `maxBlockSize` transactions or when `blockTimeout` seconds have passed since its first transaction, whichever comes first.
- **Optimistic execution**: a transfer between two wallets of the node's own organization runs on the node right away and the client gets its reply before the block arrives. Running it again is skipped when the block is delivered.
- **Causal consistency for transfers**: each transfer records which earlier transfers on the same wallets it depends on (`dependency_tx_ids`) and does not run until they have run.
- **Digital signatures (SHA256withRSA)**:
  - clients sign every transaction with their private key, and nodes verify the signature before accepting it;
  - the sequencer signs every block, and nodes verify the signature before applying it.
- **Organization-based access control**: each node belongs to an organization and only accepts operations from users of that organization.
- **Client failover**: blocking requests that time out or hit an unavailable node are retried on the next node.
- **Idempotent requests**: every transaction has a UUID. Nodes store execution results, so a request retried on another node gets the same answer and is not run twice. The sequencer drops duplicate broadcasts.
- **Fault injection**: the client can ask a node to delay any request by *n* seconds. The delay travels as gRPC metadata and a server interceptor applies it. This makes it possible to test concurrency, timeouts and failover.
- **Blocking and asynchronous client operations**, plus a debug command that dumps a node's whole blockchain.

---

## Architecture

```mermaid
flowchart LR
    subgraph Clients
        C1[Client]
        C2[Client]
    end

    subgraph Org A
        N1[Node<br/>OrgA]
    end
    subgraph Org B
        N2[Node<br/>OrgB]
    end
    subgraph Org C
        N3[Node<br/>OrgC]
    end

    S[(Sequencer)]

    C1 -- "signed requests (NodeService)" --> N1
    C1 -.failover.-> N2
    C2 --> N3

    N1 -- "Broadcast(SignedTransaction)" --> S
    N2 -- Broadcast --> S
    N3 -- Broadcast --> S

    S -- "DeliverBlock -> SignedBlock" --> N1
    S -- DeliverBlock --> N2
    S -- DeliverBlock --> N3
```

| Component | Role |
|-----------|------|
| **Client** | Interactive CLI. Signs operations with the user's private key and sends them to a chosen node, blocking or asynchronous, failing over to other nodes when needed. |
| **Node** | Replica of the ledger. Validates and authenticates client requests, forwards them to the sequencer, pulls signed blocks, checks their signature and applies them. Runs eligible transfers optimistically. |
| **Sequencer** | Puts all transactions into one global order, groups them into numbered blocks, signs each block and hands blocks out to nodes on request (long polling). |
| **Contract** | `.proto` definitions of all messages and services. Java stubs are generated at build time. |
| **Crypto** | Shared helpers to load RSA keys (PKCS#8 / X.509 DER) and to sign and verify data with `SHA256withRSA`. |

---

## How it works

### Domain

- A **wallet** has an id, an owner (user) and a balance.
- Users belong to organizations:

  | Organization | Users |
  |--------------|-------|
  | `OrgA` | `BC`, `Alice`, `Bob`, `Charlie` |
  | `OrgB` | `David`, `Emma`, `Fred` |
  | `OrgC` | `Ginger`, `Henry`, `Iris` |

- At startup every node holds one wallet, `bc`, owned by `BC` (the central bank), with **1000** coins.
- Operations: `CreateWallet`, `DeleteWallet` (balance must be 0 and the caller must own the wallet), `Transfer` (the caller must own the source wallet, the amount must be positive and the balance must cover it), and `ReadBalance`.

### Write path (create / delete / cross-organization transfer)

1. The client builds a `Transaction`, signs its serialized bytes and sends the request to a node.
2. The node checks the id format, the **client signature** and that the user belongs to the node's **organization**.
3. If the transaction id is already in the ledger, the node returns the stored result (idempotency).
4. Otherwise the node wraps it in a `SignedTransaction`, broadcasts it to the sequencer and waits.
5. A background thread on every node keeps asking for the next block (`DeliverBlock(n)`). The sequencer holds the call until block *n* is closed. The node checks the **sequencer's signature**, appends the block to its ledger and runs its transactions in order.
6. The waiting request is woken up and the client gets the result.

### Optimistic path (transfer inside one organization)

If the source and destination wallets both belong to users of the node's organization:

1. The node computes the transfer's **causal dependencies**: the last transfer that touched the source wallet and the last that touched the destination wallet.
2. It broadcasts the transaction to the sequencer.
3. It waits until all dependencies have run, optimistically or through a block.
4. It validates the transfer against local state, **runs it right away** and answers the client.
5. When the block carrying this transfer arrives, the node sees it has already run, **does not run it again** and marks it as confirmed.

Transfers that involve a wallet from another organization always take the total-order path above.

### Reads

`ReadBalance` and `GetBlockchainState` are served from the node's local state and do not go through the sequencer.

---

## gRPC API

Defined in [`contract/src/main/proto`](contract/src/main/proto).

**`NodeService`** (client -> node)

| RPC | Request | Description |
|-----|---------|-------------|
| `CreateWallet` | `userId`, `walletId`, `transactionId`, `signature` | Creates a wallet for the user |
| `DeleteWallet` | `userId`, `walletId`, `transactionId`, `signature` | Deletes an empty wallet |
| `Transfer` | `src_userId`, `src_walletId`, `dst_walletId`, `value`, `transactionId`, `signature` | Moves coins between wallets |
| `ReadBalance` | `walletId` | Returns the wallet's balance |
| `GetBlockchainState` | – | Returns every block the node has applied |

**`SequencerService`** (node -> sequencer)

| RPC | Request | Response | Description |
|-----|---------|----------|-------------|
| `Broadcast` | `SignedTransaction` | – | Submits a transaction for ordering |
| `DeliverBlock` | `block_number` | `SignedBlock` | Waits until the block is closed, then returns it signed |

---

## Project structure

```
BlockchainIST/
├── contract/      # .proto files (client-node, node-sequencer, common messages)
├── crypto/        # KeyLoader + SignatureUtils (RSA / SHA256withRSA)
├── client/        # ClientMain, CommandProcessor, gRPC client stubs, user private keys
├── node/          # NodeMain, NodeServiceImpl, NodeState, DelayInterceptor, public keys
├── sequencer/     # SequencerMain, SequencerServiceImpl, SequencerState, sequencer private key
├── tests/         # End-to-end tests driven by input/output files
├── genkeys.sh     # Generates RSA key pairs for users or the sequencer
└── pom.xml        # Maven parent POM (multi-module)
```

---

## Getting started

### Prerequisites

- **Java 17+**
- **Maven 3.8+**

```sh
javac -version
mvn -version
```

### Build

From the project root:

```sh
mvn clean install -DskipTests
```

This generates the gRPC/Protobuf stubs from `contract` and installs every module in your local Maven repository.

### Run

Open a separate terminal for each process. All commands run from the project root.

**1. Start the sequencer** (port `3001`, at most 4 transactions per block, 5-second block timeout):

```sh
mvn -pl sequencer exec:java -Dexec.args="3001 4 5"
```

**2. Start one or more nodes.** Arguments: `<port> <organization> <sequencerHost:sequencerPort>`.

```sh
# Node of OrgA on port 2001
mvn -pl node exec:java -Dexec.args="2001 OrgA localhost:3001"

# (optional) Node of OrgB on port 2002
mvn -pl node exec:java -Dexec.args="2002 OrgB localhost:3001"
```

**3. Start the client** with the list of nodes it can reach (`host:port:organization`). Their order sets the node index used in commands.

```sh
mvn -pl client exec:java -Dexec.args="localhost:2001:OrgA localhost:2002:OrgB"
```

> Add `-Ddebug` to any of the commands above to print detailed debug messages on `stderr`.

### Example session

```text
> C Alice alice1 0 0          # Alice creates wallet "alice1" through node 0
OK 1

> T BC bc alice1 100 0 0      # The central bank sends 100 coins to alice1
OK 2

> S alice1 0 0                # Read alice1's balance
OK 3
100

> T Alice alice1 bc 100 0 3   # Send the coins back, with node 0 told to wait 3 s first
OK 4

> E Alice alice1 0 0          # Delete the now-empty wallet
OK 5

> B 0                         # Dump node 0's blockchain
OK 6
blocks { block_number: 1 transactions { ... } }

> X
```

---

## Client commands

Uppercase letters are **blocking** commands and lowercase letters are **asynchronous** ones. `node_index` is a position in the client's node list (starting at 0). `node_delay` is the number of seconds the node waits before handling the request.

| Command | Description |
|---------|-------------|
| `C\|c <user_id> <wallet_id> <node_index> <node_delay>` | Create a wallet |
| `E\|e <user_id> <wallet_id> <node_index> <node_delay>` | Delete a wallet |
| `S <wallet_id> <node_index> <node_delay>` | Read a wallet's balance |
| `T\|t <src_user_id> <src_wallet_id> <dst_wallet_id> <amount> <node_index> <node_delay>` | Transfer coins |
| `B <node_index>` | Print the node's blockchain (debug) |
| `P <seconds>` | Pause the client |
| `X` | Exit |

Each command prints `OK <n>` (plus the response, if it has one) when it succeeds, or `ERRO <n>` followed by the error message when it fails. `<n>` is the command's sequence number.

---

## Testing

[`tests/`](tests) holds an end-to-end test suite. Each `tests/inputs/inputNN.txt` is a script of client commands and `tests/outputs/outNN.txt` is the output it should produce. The tests cover wallet creation and deletion, transfers, insufficient balance, wrong owners, wallets that do not exist, and attempts to delete a wallet that still has coins.

```sh
# 1. Build
mvn clean install -DskipTests

# 2. Start a fresh sequencer and an OrgA node (the tests use OrgA users)
mvn -pl sequencer exec:java -Dexec.args="3001 4 1"
mvn -pl node exec:java -Dexec.args="2001 OrgA localhost:3001"

# 3. Run the suite
./tests/run_tests.sh
```

The script starts a new client for each test, compares its output with the expected file and reports `PASSED` or `FAILED`. The output each test actually produced goes to `tests/test-outputs/`. The tests expect a node with fresh state, so restart the node and the sequencer before each run.

---

## Cryptographic keys

The repository ships with **RSA-2048 demo key pairs**, for demonstration only:

| Location | Content |
|----------|---------|
| `client/src/main/resources/<User>.priv` | User private keys (PKCS#8, DER) |
| `node/src/main/resources/<User>.pub` | User public keys (X.509, DER) |
| `sequencer/src/main/resources/Seq.priv` | Sequencer private key |
| `node/src/main/resources/seq/Seq.pub` | Sequencer public key |

To generate a new key pair (requires `openssl`), run from the project root:

```sh
./genkeys.sh Alice   # user key pair
./genkeys.sh Seq     # sequencer key pair
```

Rebuild the project afterwards so the new keys are packaged.

---

## Authors

Developed as the project for the **Distributed Systems** course (2025/2026) at [Instituto Superior Técnico](https://tecnico.ulisboa.pt/), University of Lisbon.

