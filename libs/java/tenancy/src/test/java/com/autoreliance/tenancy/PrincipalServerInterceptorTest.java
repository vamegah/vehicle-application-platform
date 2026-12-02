package com.autoreliance.tenancy;

import static com.autoreliance.tenancy.Tokens.TENANT_A;
import static com.autoreliance.tenancy.Tokens.TENANT_B;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import io.grpc.CallOptions;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.ServerCalls;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Unit tests of the gRPC server interceptor (task 4.4) over an in-process server; request messages are dynamic protobuf. */
class PrincipalServerInterceptorTest {

    static final String AUD = "configuration-assurance";
    static final Descriptor REQUEST = descriptor("ValidationRequest", true);
    static final Descriptor NO_TENANT_FIELD = descriptor("Untenanted", false);

    final Tokens tokens = Tokens.generate("internal-principal:1");
    final List<Rejection> rejections = new CopyOnWriteArrayList<>();
    final List<UUID> handled = new CopyOnWriteArrayList<>();
    Server server;
    ManagedChannel channel;

    static Descriptor descriptor(String name, boolean withTenant) {
        DescriptorProto.Builder m = DescriptorProto.newBuilder().setName(name);
        if (withTenant) {
            m.addField(FieldDescriptorProto.newBuilder().setName("tenant_id").setNumber(1).setType(FieldDescriptorProto.Type.TYPE_STRING));
        }
        m.addField(FieldDescriptorProto.newBuilder().setName("snapshot_id").setNumber(2).setType(FieldDescriptorProto.Type.TYPE_STRING));
        try {
            FileDescriptorProto file = FileDescriptorProto.newBuilder().setName(name + ".proto").setPackage("autoreliance.test.v1")
                    .setSyntax("proto3").addMessageType(m).build();
            return FileDescriptor.buildFrom(file, new FileDescriptor[0]).findMessageTypeByName(name);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    static MethodDescriptor<DynamicMessage, DynamicMessage> method(String name, Descriptor type) {
        return MethodDescriptor.<DynamicMessage, DynamicMessage>newBuilder().setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(MethodDescriptor.generateFullMethodName("autoreliance.test.v1.Validation", name))
                .setRequestMarshaller(ProtoUtils.marshaller(DynamicMessage.getDefaultInstance(type)))
                .setResponseMarshaller(ProtoUtils.marshaller(DynamicMessage.getDefaultInstance(type))).build();
    }

    static final MethodDescriptor<DynamicMessage, DynamicMessage> VALIDATE = method("Validate", REQUEST);
    static final MethodDescriptor<DynamicMessage, DynamicMessage> UNTENANTED = method("Untenanted", NO_TENANT_FIELD);

    @BeforeEach
    void start() throws Exception {
        String name = "tenancy-" + UUID.randomUUID();
        ServerServiceDefinition service = ServerServiceDefinition.builder("autoreliance.test.v1.Validation")
                .addMethod(VALIDATE, ServerCalls.asyncUnaryCall((req, out) -> {
                    handled.add(PrincipalContext.requireTenantId());
                    assertThat(PrincipalServerInterceptor.PRINCIPAL.get()).isInstanceOf(TenantPrincipal.class);
                    out.onNext(req);
                    out.onCompleted();
                }))
                .addMethod(UNTENANTED, ServerCalls.asyncUnaryCall((req, out) -> {
                    handled.add(PrincipalContext.requireTenantId());
                    out.onNext(req);
                    out.onCompleted();
                })).build();
        server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(ServerInterceptors.intercept(service, new PrincipalServerInterceptor(tokens.verifier(), AUD, rejections::add)))
                .build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @AfterEach
    void stop() {
        channel.shutdownNow();
        server.shutdownNow();
    }

    static DynamicMessage request(Descriptor type, String tenant) {
        DynamicMessage.Builder b = DynamicMessage.newBuilder(type).setField(type.findFieldByName("snapshot_id"), "fictional-snapshot");
        if (tenant != null) {
            b.setField(type.findFieldByName("tenant_id"), tenant);
        }
        return b.build();
    }

    DynamicMessage call(MethodDescriptor<DynamicMessage, DynamicMessage> m, DynamicMessage req, String bearer, String tenantHeader) {
        Metadata md = new Metadata();
        if (bearer != null) {
            md.put(PrincipalServerInterceptor.AUTHORIZATION, "Bearer " + bearer);
        }
        if (tenantHeader != null) {
            md.put(PrincipalServerInterceptor.TENANT, tenantHeader);
        }
        var ch = ClientInterceptors.intercept(channel, MetadataUtils.newAttachHeadersInterceptor(md));
        return ClientCalls.blockingUnaryCall(ch, m, CallOptions.DEFAULT, req);
    }

    static void status(Runnable r, Status.Code code) {
        assertThatThrownBy(r::run).isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(e.getStatus().getCode()).isEqualTo(code));
    }

    @Test
    void aMatchingTenantIdReachesTheHandlerWithThePrincipalBound() {
        DynamicMessage out = call(VALIDATE, request(REQUEST, TENANT_A), tokens.tenantToken(TENANT_A, AUD), TENANT_A);
        assertThat(out.getField(REQUEST.findFieldByName("tenant_id"))).isEqualTo(TENANT_A);
        assertThat(handled).containsExactly(UUID.fromString(TENANT_A));
        assertThat(PrincipalContext.current()).isEmpty();
    }

    @Test
    void aTenantIdThatDiffersFromThePrincipalIsPermissionDenied() {
        status(() -> call(VALIDATE, request(REQUEST, TENANT_B), tokens.tenantToken(TENANT_A, AUD), null), Status.Code.PERMISSION_DENIED);
        assertThat(handled).isEmpty();
        assertThat(rejections).singleElement().satisfies(x -> {
            assertThat(x.kind()).isEqualTo(Rejection.Kind.TENANT_MISMATCH);
            assertThat(x.claimedTenant()).isEqualTo(TENANT_B);
            assertThat(x.route()).isEqualTo("autoreliance.test.v1.Validation/Validate");
        });
    }

    @Test
    void aMissingTenantIdOrARequestTypeWithoutTheFieldIsPermissionDenied() {
        status(() -> call(VALIDATE, request(REQUEST, null), tokens.tenantToken(TENANT_A, AUD), null), Status.Code.PERMISSION_DENIED);
        status(() -> call(UNTENANTED, request(NO_TENANT_FIELD, null), tokens.tenantToken(TENANT_A, AUD), null), Status.Code.PERMISSION_DENIED);
        assertThat(handled).isEmpty();
    }

    @Test
    void noPrincipalOrABareTenantHeaderIsUnauthenticated() {
        status(() -> call(VALIDATE, request(REQUEST, TENANT_A), null, null), Status.Code.UNAUTHENTICATED);
        status(() -> call(VALIDATE, request(REQUEST, TENANT_A), null, TENANT_A), Status.Code.UNAUTHENTICATED);
        status(() -> call(VALIDATE, request(REQUEST, TENANT_A), "tampered.token.value", null), Status.Code.UNAUTHENTICATED);
        status(() -> call(VALIDATE, request(REQUEST, TENANT_A), tokens.tenantToken(TENANT_A, "release-assurance"), null),
                Status.Code.UNAUTHENTICATED);
        assertThat(handled).isEmpty();
        assertThat(rejections).hasSize(4).allSatisfy(x -> assertThat(x.kind()).isEqualTo(Rejection.Kind.UNAUTHENTICATED));
    }

    @Test
    void aTenantHeaderMismatchOrAnOperatorPrincipalIsPermissionDenied() {
        status(() -> call(VALIDATE, request(REQUEST, TENANT_A), tokens.tenantToken(TENANT_A, AUD), TENANT_B), Status.Code.PERMISSION_DENIED);
        status(() -> call(VALIDATE, request(REQUEST, TENANT_A), tokens.operatorToken(TENANT_A, AUD), null), Status.Code.PERMISSION_DENIED);
        assertThat(handled).isEmpty();
        assertThat(rejections).extracting(Rejection::kind).containsExactly(Rejection.Kind.TENANT_MISMATCH, Rejection.Kind.NO_TENANT);
    }
}
