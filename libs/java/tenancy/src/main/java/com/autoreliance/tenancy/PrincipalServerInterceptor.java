package com.autoreliance.tenancy;

import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.MessageOrBuilder;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import java.util.ArrayList;
import java.util.List;

/**
 * gRPC server interceptor (design "Internal principal and tenant trust", Req 7.9, 15.11). The Internal_Principal
 * travels in call metadata as {@code authorization: Bearer <jws>}. A missing or invalid principal closes the call with
 * {@code UNAUTHENTICATED}; a principal with no tenant, an informational {@code x-tenant-id} that differs, or a request
 * message whose {@code tenant_id} field differs from the principal's tenant closes it with {@code PERMISSION_DENIED},
 * before the handler sees the message. Every request message must have a string {@code tenant_id} field
 * (api-standards.md). The principal is available through {@link #PRINCIPAL} and {@link PrincipalContext} in the handler.
 */
public final class PrincipalServerInterceptor implements ServerInterceptor {

    public static final Metadata.Key<String> AUTHORIZATION = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    public static final Metadata.Key<String> TENANT = Metadata.Key.of("x-tenant-id", Metadata.ASCII_STRING_MARSHALLER);
    public static final Context.Key<RequestPrincipal> PRINCIPAL = Context.key("autoreliance.principal");

    private final PrincipalVerifier verifier;
    private final String audience;
    private final Rejection.Listener listener;

    public PrincipalServerInterceptor(PrincipalVerifier verifier, String audience, Rejection.Listener listener) {
        this.verifier = verifier;
        this.audience = audience;
        this.listener = listener;
    }

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call, Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {
        String method = call.getMethodDescriptor().getFullMethodName();
        List<String> auth = values(headers.getAll(AUTHORIZATION));
        List<String> claimedTenants = values(headers.getAll(TENANT));
        String claimed = claimedTenants.isEmpty() ? null : claimedTenants.get(0);
        if (auth.size() != 1 || !auth.get(0).startsWith("Bearer ")) {
            return deny(call, Status.UNAUTHENTICATED, new Rejection(Rejection.Kind.UNAUTHENTICATED,
                    claimed != null ? "a bare x-tenant-id without a verified Internal_Principal is rejected" : "no Internal_Principal",
                    null, null, claimed, method));
        }
        RequestPrincipal principal;
        try {
            principal = verifier.verify(auth.get(0).substring("Bearer ".length()).strip(), audience);
        } catch (PrincipalVerificationException e) {
            return deny(call, Status.UNAUTHENTICATED, new Rejection(Rejection.Kind.UNAUTHENTICATED, e.getMessage(), null, null, claimed, method));
        }
        if (!(principal instanceof TenantPrincipal tenant)) {
            return deny(call, Status.PERMISSION_DENIED, new Rejection(Rejection.Kind.NO_TENANT,
                    "a principal with no tenant cannot call a tenant-scoped gRPC method", principal.subject(), null, null, method));
        }
        String own = tenant.tenantId().toString();
        for (String c : claimedTenants) {
            if (!own.equals(c)) {
                return deny(call, Status.PERMISSION_DENIED, new Rejection(Rejection.Kind.TENANT_MISMATCH,
                        "x-tenant-id differs from the principal tenant", tenant.subject(), own, c, method));
            }
        }
        Context ctx = Context.current().withValue(PRINCIPAL, tenant);
        ServerCall.Listener<ReqT> delegate = Contexts.interceptCall(ctx, call, headers, next);
        return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(delegate) {
            private boolean rejected;

            @Override
            public void onMessage(ReqT message) {
                if (rejected) {
                    return;
                }
                String requestTenant = tenantIdOf(message);
                if (!own.equals(requestTenant)) {
                    rejected = true;
                    listener.rejected(new Rejection(Rejection.Kind.TENANT_MISMATCH,
                            requestTenant == null ? "the request has no tenant_id field" : "tenant_id differs from the principal tenant",
                            tenant.subject(), own, requestTenant, method));
                    call.close(Status.PERMISSION_DENIED.withDescription("tenant_id does not match the Internal_Principal"), new Metadata());
                    return;
                }
                try (PrincipalContext.Scope ignored = PrincipalContext.bind(tenant)) {
                    super.onMessage(message);
                }
            }

            @Override
            public void onHalfClose() {
                if (rejected) {
                    return;
                }
                try (PrincipalContext.Scope ignored = PrincipalContext.bind(tenant)) {
                    super.onHalfClose();
                }
            }

            @Override
            public void onReady() {
                if (rejected) {
                    return;
                }
                try (PrincipalContext.Scope ignored = PrincipalContext.bind(tenant)) {
                    super.onReady();
                }
            }

            @Override
            public void onCancel() {
                try (PrincipalContext.Scope ignored = PrincipalContext.bind(tenant)) {
                    super.onCancel();
                }
            }

            @Override
            public void onComplete() {
                try (PrincipalContext.Scope ignored = PrincipalContext.bind(tenant)) {
                    super.onComplete();
                }
            }
        };
    }

    static String tenantIdOf(Object message) {
        if (!(message instanceof MessageOrBuilder m)) {
            return null;
        }
        FieldDescriptor f = m.getDescriptorForType().findFieldByName("tenant_id");
        if (f == null || f.isRepeated() || f.getJavaType() != FieldDescriptor.JavaType.STRING) {
            return null;
        }
        return (String) m.getField(f);
    }

    private <ReqT, RespT> ServerCall.Listener<ReqT> deny(ServerCall<ReqT, RespT> call, Status status, Rejection rejection) {
        listener.rejected(rejection);
        call.close(status.withDescription(rejection.reason()), new Metadata());
        return new ServerCall.Listener<>() { };
    }

    private static List<String> values(Iterable<String> all) {
        List<String> out = new ArrayList<>();
        if (all != null) {
            all.forEach(out::add);
        }
        return out;
    }
}
