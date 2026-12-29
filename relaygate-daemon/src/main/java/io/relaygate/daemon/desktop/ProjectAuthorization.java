package io.relaygate.daemon.desktop;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Strict project directory whitelist controlling which native desktop sessions may be
 * discovered, bound, read, or messaged.
 */
public final class ProjectAuthorization {

    private final Set<Path> authorizedRoots;

    public ProjectAuthorization(List<Path> roots) {
        Set<Path> canonical = new LinkedHashSet<>();
        if (roots != null) {
            for (Path root : roots) {
                if (root != null) {
                    canonical.add(canonicalize(root));
                }
            }
        }
        this.authorizedRoots = Collections.unmodifiableSet(canonical);
    }

    public static ProjectAuthorization fromEnvOrDefault(String envValue, File fallbackWorkDir) {
        List<Path> roots = new ArrayList<>();
        if (envValue != null && !envValue.isBlank()) {
            // Split on comma or platform path separator (on macOS ':' is pathSeparator, avoid splitting Windows drive letters)
            String[] tokens = envValue.split("[,;]|" + java.util.regex.Pattern.quote(File.pathSeparator));
            for (String token : tokens) {
                String trimmed = token.trim();
                if (!trimmed.isEmpty()) {
                    roots.add(Path.of(trimmed));
                }
            }
        }
        if (roots.isEmpty() && fallbackWorkDir != null) {
            roots.add(fallbackWorkDir.toPath());
        }
        return new ProjectAuthorization(roots);
    }

    public Set<Path> authorizedRoots() {
        return authorizedRoots;
    }

    public boolean isAuthorized(String projectPath) {
        if (projectPath == null || projectPath.isBlank()) {
            return false;
        }
        try {
            return isAuthorized(Path.of(projectPath.trim()));
        } catch (Exception e) {
            return false;
        }
    }

    public boolean isAuthorized(Path candidate) {
        if (candidate == null || authorizedRoots.isEmpty()) {
            return false;
        }
        Path normalized = canonicalize(candidate);
        for (Path root : authorizedRoots) {
            if (normalized.startsWith(root)) {
                return true;
            }
        }
        return false;
    }

    public String requireAuthorized(String projectPath) {
        if (projectPath == null || projectPath.isBlank()) {
            throw new DesktopBridgeException("unauthorized_project", "projectRoot is required for desktop session binding");
        }
        Path canonical = canonicalize(Path.of(projectPath.trim()));
        if (!isAuthorized(canonical)) {
            throw new DesktopBridgeException("unauthorized_project",
                    "projectRoot is outside authorized whitelist: " + projectPath);
        }
        return canonical.toString();
    }

    public static Path canonicalize(Path path) {
        Path abs = path.toAbsolutePath().normalize();
        try {
            if (Files.exists(abs)) {
                return abs.toRealPath();
            }
        } catch (IOException ignored) {
        }
        // Walk up to the nearest existing ancestor to resolve macOS /var -> /private/var symlinks
        Path cursor = abs;
        List<Path> tail = new ArrayList<>();
        while (cursor != null && !Files.exists(cursor)) {
            Path fileName = cursor.getFileName();
            if (fileName != null) {
                tail.add(0, fileName);
            }
            cursor = cursor.getParent();
        }
        if (cursor != null) {
            try {
                Path resolved = cursor.toRealPath();
                for (Path part : tail) {
                    resolved = resolved.resolve(part);
                }
                return resolved.normalize();
            } catch (IOException ignored) {
            }
        }
        return abs;
    }
}
