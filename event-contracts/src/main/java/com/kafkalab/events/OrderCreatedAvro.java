package com.kafkalab.events;

import org.apache.avro.message.RawMessageDecoder;
import org.apache.avro.specific.SpecificData;
import org.apache.avro.util.ClassSecurityValidator;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;

public final class OrderCreatedAvro {
    // The previous v1 schema has the same binary fields and order. Only its namespace changed.
    private static final byte[] PREVIOUS_V1_HEADER = HexFormat.of().parseHex("c301bd1dba663cc5352e");
    private static final RawMessageDecoder<OrderCreatedV1> PREVIOUS_V1_DECODER;

    static {
        var trustedRecord = ClassSecurityValidator.builder().add(OrderCreatedV1.class).build();
        ClassSecurityValidator.setGlobal(
                ClassSecurityValidator.composite(ClassSecurityValidator.getGlobal(), trustedRecord));
        PREVIOUS_V1_DECODER = new RawMessageDecoder<>(
                SpecificData.getForClass(OrderCreatedV1.class), OrderCreatedV1.getClassSchema());
    }

    private OrderCreatedAvro() {
    }

    public static byte[] encode(OrderCreatedV1 event) {
        try {
            var buffer = event.toByteBuffer();
            var payload = new byte[buffer.remaining()];
            buffer.get(payload);
            return payload;
        } catch (IOException exception) {
            throw new UncheckedIOException("Could not encode order event " + event.getEventId(), exception);
        }
    }

    public static OrderCreatedV1 decode(byte[] payload) {
        try {
            int headerLength = PREVIOUS_V1_HEADER.length;
            if (payload.length >= headerLength
                    && Arrays.equals(payload, 0, headerLength, PREVIOUS_V1_HEADER, 0, headerLength)) {
                return PREVIOUS_V1_DECODER.decode(ByteBuffer.wrap(payload, headerLength, payload.length - headerLength));
            }
            return OrderCreatedV1.fromByteBuffer(ByteBuffer.wrap(payload));
        } catch (IOException exception) {
            throw new UncheckedIOException("Could not decode the order event", exception);
        }
    }
}
