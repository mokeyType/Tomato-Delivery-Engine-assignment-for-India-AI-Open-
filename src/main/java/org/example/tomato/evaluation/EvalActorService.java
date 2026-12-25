package org.example.tomato.evaluation;

import lombok.extern.slf4j.Slf4j;
import org.example.tomato.auth.JwtService;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.restaurant.Restaurant;
import org.example.tomato.restaurant.RestaurantRepository;
import org.example.tomato.rider.Rider;
import org.example.tomato.rider.RiderLocationService;
import org.example.tomato.rider.RiderRepository;
import org.example.tomato.user.User;
import org.example.tomato.user.UserRepository;
import org.example.tomato.user.UserRole;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Slf4j
@Service
public class EvalActorService {

    private final TomatoProperties properties;
    private final UserRepository userRepository;
    private final RestaurantRepository restaurantRepository;
    private final RiderRepository riderRepository;
    private final RiderLocationService riderLocationService;
    private final JwtService jwtService;
    private final TransactionTemplate transactionTemplate;
    // Hash ONE password once and reuse it strictly for eval actors so creating hundreds of actors is fast
    private final String cachedEvalPasswordHash;

    public EvalActorService(TomatoProperties properties,
                            UserRepository userRepository,
                            RestaurantRepository restaurantRepository,
                            RiderRepository riderRepository,
                            RiderLocationService riderLocationService,
                            JwtService jwtService,
                            PasswordEncoder passwordEncoder,
                            TransactionTemplate transactionTemplate) {
        this.properties = properties;
        this.userRepository = userRepository;
        this.restaurantRepository = restaurantRepository;
        this.riderRepository = riderRepository;
        this.riderLocationService = riderLocationService;
        this.jwtService = jwtService;
        this.transactionTemplate = transactionTemplate;
        this.cachedEvalPasswordHash = passwordEncoder.encode(properties.getEval().getDefaultPassword());
    }

    public EvalDtos.CreateActorsResponse createActors(EvalDtos.CreateActorsRequest request) {
        String batchId = UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        int capacity = request.effectiveRiderCapacity();
        double baseLat = request.near().lat().doubleValue();
        double baseLng = request.near().lng().doubleValue();

        List<SeededRider> seededRiders = new ArrayList<>(request.riders());
        List<EvalDtos.EvalRestaurant> restaurantResponses = new ArrayList<>(request.restaurants());
        List<EvalDtos.EvalCustomer> customerResponses = new ArrayList<>(request.customers());

        // Commit SQL actor records first so Redis seeding never holds a DB lock
        transactionTemplate.executeWithoutResult(status -> {
            for (int i = 0; i < request.riders(); i++) {
                String email = "eval-rider-" + batchId + "-" + i + "@tomato.eval";
                User user = userRepository.save(new User("Eval Rider " + i, email, cachedEvalPasswordHash, UserRole.RIDER));
                Rider rider = riderRepository.save(new Rider(user, capacity));
                double[] offset = smallOffset(i);
                double lat = baseLat + offset[0];
                double lng = baseLng + offset[1];
                String token = jwtService.issueToken(user.getId(), user.getEmail(), UserRole.RIDER);
                seededRiders.add(new SeededRider(new EvalDtos.EvalRider(rider.getId(), token, capacity), lat, lng));
            }

            for (int i = 0; i < request.restaurants(); i++) {
                String email = "eval-rest-" + batchId + "-" + i + "@tomato.eval";
                User user = userRepository.save(new User("Eval Restaurant " + i, email, cachedEvalPasswordHash, UserRole.RESTAURANT));
                double[] offset = smallOffset(i);
                BigDecimal lat = BigDecimal.valueOf(clampLat(baseLat + offset[0])).setScale(6, RoundingMode.HALF_UP);
                BigDecimal lng = BigDecimal.valueOf(clampLng(baseLng + offset[1])).setScale(6, RoundingMode.HALF_UP);
                Restaurant restaurant = restaurantRepository.save(new Restaurant(user, "Eval Restaurant " + i, lat, lng));
                String token = jwtService.issueToken(user.getId(), user.getEmail(), UserRole.RESTAURANT);
                restaurantResponses.add(new EvalDtos.EvalRestaurant(restaurant.getId(), token));
            }

            for (int i = 0; i < request.customers(); i++) {
                String email = "eval-cust-" + batchId + "-" + i + "@tomato.eval";
                User user = userRepository.save(new User("Eval Customer " + i, email, cachedEvalPasswordHash, UserRole.CUSTOMER));
                String token = jwtService.issueToken(user.getId(), user.getEmail(), UserRole.CUSTOMER);
                customerResponses.add(new EvalDtos.EvalCustomer(user.getId(), token));
            }
        });

        // Write eval riders into Redis GEO + last_seen immediately so they can receive offers right away.
        // Without fresh pings they go offline automatically after 60 seconds.
        long nowMs = System.currentTimeMillis();
        List<EvalDtos.EvalRider> riderResponses = new ArrayList<>(seededRiders.size());
        for (SeededRider sr : seededRiders) {
            try {
                riderLocationService.recordLocation(sr.dto().id(), clampLat(sr.lat()), clampLng(sr.lng()), nowMs);
                riderLocationService.updateAvailabilityCache(sr.dto().id(), sr.dto().capacity(), 0, 0);
            } catch (Exception ex) {
                log.warn("Failed to seed Redis presence for eval rider {}: {}", sr.dto().id(), ex.getMessage());
            }
            riderResponses.add(sr.dto());
        }

        return new EvalDtos.CreateActorsResponse(riderResponses, restaurantResponses, customerResponses);
    }

    /**
     * Deterministic coordinate spread (~670 m to ~1.78 km) around the requested anchor point.
     * Spreads restaurants and riders across multiple city sectors while staying inside the 2.0 km initial dispatch radius.
     */
    private double[] smallOffset(int index) {
        double angle = index * 2.399963229728653; // golden angle
        double radiusDeg = 0.006 * Math.sqrt(index); // ~670m * sqrt(index)
        return new double[]{
                Math.max(-0.016, Math.min(0.016, radiusDeg * Math.sin(angle))),
                Math.max(-0.016, Math.min(0.016, radiusDeg * Math.cos(angle)))
        };
    }

    private double clampLat(double lat) {
        return Math.max(-85.0, Math.min(85.0, lat));
    }

    private double clampLng(double lng) {
        return Math.max(-179.9, Math.min(179.9, lng));
    }

    private record SeededRider(EvalDtos.EvalRider dto, double lat, double lng) {
    }
}
