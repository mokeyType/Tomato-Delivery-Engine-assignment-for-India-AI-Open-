package org.example.tomato.common.util;

public final class GeoMath {

    private static final double EARTH_RADIUS_KM = 6371.0088;

    private GeoMath() {
    }

    public static double haversineKm(double lat1, double lng1, double lat2, double lng2) {
        double dLat = Math.toRadians(lat2 - lat1);
        double dLng = Math.toRadians(lng2 - lng1);
        double a = Math.sin(dLat / 2) * Math.sin(dLat / 2)
                + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2))
                * Math.sin(dLng / 2) * Math.sin(dLng / 2);
        double c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
        return EARTH_RADIUS_KM * c;
    }

    public static long estimateEtaSeconds(double distanceKm, double roadFactor, double avgSpeedKmh) {
        if (avgSpeedKmh <= 0) {
            return 0;
        }
        double effectiveKm = Math.max(0.0, distanceKm) * Math.max(1.0, roadFactor);
        return Math.max(30L, Math.round((effectiveKm / avgSpeedKmh) * 3600.0));
    }
}
