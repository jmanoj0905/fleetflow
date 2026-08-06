package com.fleetflow.booking.error;

public class NotFoundException extends RuntimeException {
    public NotFoundException(String message) { super(message); }
}
