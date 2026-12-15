/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.vitess.connection;

/**
 * Signals that the VStream copy has completed on all shards and that, because {@code snapshot.mode}
 * is {@code initial_only}, the connector must stop consuming the VStream. This is not a failure.
 */
public class VStreamCopyCompletedEventException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public VStreamCopyCompletedEventException() {
        super("VStream copy completed on all shards and snapshot.mode is initial_only");
    }
}
