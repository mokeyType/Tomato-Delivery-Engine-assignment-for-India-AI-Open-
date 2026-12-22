package org.example.tomato.evaluation;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.error.ApiException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/eval")
@RequiredArgsConstructor
@Tag(name = "Evaluation")
public class EvalActorController {

    private final TomatoProperties properties;
    private final EvalActorService evalActorService;

    @PostMapping("/actors")
    @Operation(summary = "Provision evaluation actors (environment-gated via EVAL_ENABLED)")
    public ResponseEntity<EvalDtos.CreateActorsResponse> createActors(
            @Valid @RequestBody EvalDtos.CreateActorsRequest request) {
        if (!properties.getEval().isEnabled()) {
            throw ApiException.notFound("EVAL_DISABLED", "Evaluation endpoint is disabled.");
        }
        return ResponseEntity.status(HttpStatus.CREATED).body(evalActorService.createActors(request));
    }
}
