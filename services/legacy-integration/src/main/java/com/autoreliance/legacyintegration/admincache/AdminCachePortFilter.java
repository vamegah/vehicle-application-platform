package com.autoreliance.legacyintegration.admincache;
import com.autoreliance.tenancy.PrincipalFilter;
import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.function.IntSupplier;
import java.util.regex.Matcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
/**
 * Separates the two listeners (task 7.17; admin.yaml {@code x-internal-port}). It runs before the principal filter.
 * <ul>
 * <li>On the {@code admin-cache} port (8081/TCP) only {@code /admin/v1/layout-cache/{tenantId}} is served: any other path is 404, any
 * method other than GET is 405 ({@code Allow: GET}), and a target tenant that is not a lowercase UUID is 400 (logged, not audited, since
 * there is no tenant to record it under), each whoever calls.</li>
 * <li>On the primary listener the layout cache route is 404: it is never served there.</li>
 * </ul>
 */
public final class AdminCachePortFilter implements Filter {
    private static final Logger LOG = LoggerFactory.getLogger(AdminCachePortFilter.class);
    private static final String PREFIX = "/admin/v1/layout-cache";
    private final IntSupplier adminPort;
    public AdminCachePortFilter(IntSupplier adminPort) {
        this.adminPort = adminPort;
    }
    @Override
    public void doFilter(ServletRequest req, ServletResponse res, FilterChain chain) throws IOException, ServletException {
        HttpServletRequest request = (HttpServletRequest) req;
        HttpServletResponse response = (HttpServletResponse) res;
        String path = request.getRequestURI().substring(request.getContextPath().length());
        String traceId = PrincipalFilter.traceId(request);
        boolean admin = request.getLocalPort() == adminPort.getAsInt();
        if (!admin) {
            if (path.equals(PREFIX) || path.startsWith(PREFIX + "/")) {
                AdminCacheProblems.write(response, AdminCacheProblems.body(404, "not-found", "Not Found", "no such route", path, traceId));
                return;
            }
            chain.doFilter(req, res);
            return;
        }
        Matcher m = AdminCacheAudit.PATH.matcher(path);
        if (!m.matches()) {
            AdminCacheProblems.write(response, AdminCacheProblems.body(404, "not-found", "Not Found", "no such route", path, traceId));
            return;
        }
        if (!"GET".equals(request.getMethod())) {
            response.setHeader("Allow", "GET");
            AdminCacheProblems.write(response, AdminCacheProblems.body(405, "method-not-allowed", "Method Not Allowed", "only GET is allowed", path,
                    traceId));
            return;
        }
        if (!AdminCacheAudit.TENANT.matcher(m.group(1)).matches()) {
            LOG.warn("admin-cache call with a malformed tenant id");
            AdminCacheProblems.write(response, AdminCacheProblems.body(400, "bad-request", "Bad Request", "the target tenant is not a lowercase UUID",
                    path, traceId));
            return;
        }
        chain.doFilter(req, res);
    }
}
