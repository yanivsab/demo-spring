package com.example.demo.contracts;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public final class MessageContracts {
    public static final String CORRELATION_HEADER = "request-id";

    private MessageContracts() { }

    public record Message(@NotNull Integer id, @NotBlank String msg) { }
    public record IdRequest(@NotNull Integer id) { }
}
