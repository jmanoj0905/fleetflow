package com.fleetflow.booking.domain;

import org.hibernate.type.descriptor.ValueBinder;
import org.hibernate.type.descriptor.ValueExtractor;
import org.hibernate.type.descriptor.WrapperOptions;
import org.hibernate.type.descriptor.java.JavaType;
import org.hibernate.type.descriptor.jdbc.BasicBinder;
import org.hibernate.type.descriptor.jdbc.BasicExtractor;
import org.hibernate.type.descriptor.jdbc.JdbcType;

import java.sql.CallableStatement;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;

/**
 * Maps the Postgres {@code tstzrange} column to/from a plain {@code String}.
 *
 * Hibernate's default {@code SqlTypes.OTHER} descriptor
 * ({@code ObjectNullAsBinaryTypeJdbcType}, as of the Hibernate shipped with
 * Spring Boot 3.5.x) tries to unwrap the value as a {@code byte[]} before
 * handing it to the driver, which fails for a String-typed attribute with
 * "Could not convert 'java.lang.String' to '[B'". This descriptor binds the
 * range literal as an untyped {@code Types.OTHER} string, letting the Postgres
 * JDBC driver and server parse it into the {@code tstzrange} column type.
 */
public class TstzRangeJdbcType implements JdbcType {

    public static final TstzRangeJdbcType INSTANCE = new TstzRangeJdbcType();

    @Override
    public int getJdbcTypeCode() {
        return Types.OTHER;
    }

    @Override
    public <T> ValueBinder<T> getBinder(JavaType<T> javaType) {
        return new BasicBinder<>(javaType, this) {
            @Override
            protected void doBind(PreparedStatement st, T value, int index, WrapperOptions options)
                    throws SQLException {
                st.setObject(index, javaType.unwrap(value, String.class, options), Types.OTHER);
            }

            @Override
            protected void doBind(CallableStatement st, T value, String name, WrapperOptions options)
                    throws SQLException {
                st.setObject(name, javaType.unwrap(value, String.class, options), Types.OTHER);
            }
        };
    }

    @Override
    public <T> ValueExtractor<T> getExtractor(JavaType<T> javaType) {
        return new BasicExtractor<>(javaType, this) {
            @Override
            protected T doExtract(ResultSet rs, int paramIndex, WrapperOptions options) throws SQLException {
                return javaType.wrap(rs.getString(paramIndex), options);
            }

            @Override
            protected T doExtract(CallableStatement statement, int index, WrapperOptions options) throws SQLException {
                return javaType.wrap(statement.getString(index), options);
            }

            @Override
            protected T doExtract(CallableStatement statement, String name, WrapperOptions options) throws SQLException {
                return javaType.wrap(statement.getString(name), options);
            }
        };
    }
}
