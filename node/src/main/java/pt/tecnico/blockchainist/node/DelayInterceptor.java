package pt.tecnico.blockchainist.node;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;

public class DelayInterceptor implements ServerInterceptor {

    // Context key to store the delay value, accessible from RPC handlers
    private static final Metadata.Key<String> DELAY_SECONDS_KEY = Metadata.Key.of("delay-seconds", Metadata.ASCII_STRING_MARSHALLER);
    public static final Context.Key<Integer> DELAY_CONTEXT_KEY = Context.key("delay-seconds");

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call,
            Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {

        // Read the delay from metadata, default to 0
        int delay = 0;
        String delayStr = headers.get(DELAY_SECONDS_KEY);
        if (delayStr != null) {
            try {
                delay = Integer.parseInt(delayStr);
            } catch (NumberFormatException e) {
                // ignores invalid values
            }
        }

        // Store in Context so the handler can read it
        Context ctx = Context.current().withValue(DELAY_CONTEXT_KEY, delay);
        return Contexts.interceptCall(ctx, call, headers, next);
    }
}
