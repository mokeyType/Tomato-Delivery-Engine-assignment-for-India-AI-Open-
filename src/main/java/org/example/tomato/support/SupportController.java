package org.example.tomato.support;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.example.tomato.auth.SecurityUtils;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/support")
@RequiredArgsConstructor
@Tag(name = "AI Support")
public class SupportController {

    private final SupportService supportService;

    @PostMapping("/ask")
    @Operation(summary = "Ask grounded AI support about an authorized order")
    public ResponseEntity<SupportDtos.SupportAskResponse> ask(
            @Valid @RequestBody SupportDtos.SupportAskRequest request) {
        return ResponseEntity.ok(supportService.ask(SecurityUtils.currentUser(), request));
    }
}
