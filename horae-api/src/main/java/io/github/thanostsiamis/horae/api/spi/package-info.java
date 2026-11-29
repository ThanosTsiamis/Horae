/**
 * Provider interfaces implemented by the adapter modules (in-memory, JDBC, Redis,
 * brokers). Every method maps to one atomic state transition or one SQL statement;
 * business logic stays in the services, never in an implementation.
 */
package io.github.thanostsiamis.horae.api.spi;
