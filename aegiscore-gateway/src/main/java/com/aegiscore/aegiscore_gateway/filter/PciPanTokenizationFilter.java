package com.aegiscore.aegiscore_gateway.filter;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Component
public class PciPanTokenizationFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(PciPanTokenizationFilter.class);
    private static final Pattern CARD_PAN_PATTERN = Pattern.compile("\"cardPan\"\\s*:\\s*\"([^\"]+)\"");

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {

        if (!"POST".equalsIgnoreCase(request.getMethod())
                || !request.getRequestURI().startsWith("/api/v1/transactions")) {
            filterChain.doFilter(request, response);
            return;
        }

        String rawBody = new String(request.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        Matcher matcher = CARD_PAN_PATTERN.matcher(rawBody);

        String sanitizedBody = rawBody;
        if (matcher.find()) {
            String rawPan = matcher.group(1);
            String maskedPan = maskPan(rawPan);
            String networkToken = tokenizePan(rawPan);

            log.info("[PCI-FILTER] Intercepted request | maskedPan={} | networkToken={}", maskedPan, networkToken);

            String replacement = String.format("\"networkToken\":\"%s\",\"maskedPan\":\"%s\"", networkToken, maskedPan);
            sanitizedBody = matcher.replaceFirst(Matcher.quoteReplacement(replacement));
        }

        byte[] sanitizedBytes = sanitizedBody.getBytes(StandardCharsets.UTF_8);
        HttpServletRequest wrappedRequest = new SanitizedBodyRequestWrapper(request, sanitizedBytes);
        filterChain.doFilter(wrappedRequest, response);
    }

    public static String maskPan(String rawPan) {
        String digits = rawPan.replaceAll("\\D", "");
        if (digits.length() < 8) {
            return "XXXX-XXXX-XXXX-XXXX";
        }
        return digits.substring(0, 4) + "-XXXX-XXXX-" + digits.substring(digits.length() - 4);
    }

    public static String tokenizePan(String rawPan) {
        try {
            String digits = rawPan.replaceAll("\\D", "");
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(("AEGIS_PCI_SALT_" + digits).getBytes(StandardCharsets.UTF_8));
            return "tok_" + HexFormat.of().formatHex(hash).substring(0, 24);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", e);
        }
    }

    private static class SanitizedBodyRequestWrapper extends HttpServletRequestWrapper {
        private final byte[] body;

        SanitizedBodyRequestWrapper(HttpServletRequest request, byte[] body) {
            super(request);
            this.body = body;
        }

        @Override
        public ServletInputStream getInputStream() {
            ByteArrayInputStream bais = new ByteArrayInputStream(body);
            return new ServletInputStream() {
                @Override
                public boolean isFinished() { return bais.available() == 0; }

                @Override
                public boolean isReady() { return true; }

                @Override
                public void setReadListener(ReadListener readListener) {}

                @Override
                public int read() { return bais.read(); }
            };
        }

        @Override
        public BufferedReader getReader() {
            return new BufferedReader(new InputStreamReader(getInputStream(), StandardCharsets.UTF_8));
        }

        @Override
        public int getContentLength() { return body.length; }

        @Override
        public long getContentLengthLong() { return body.length; }
    }
}