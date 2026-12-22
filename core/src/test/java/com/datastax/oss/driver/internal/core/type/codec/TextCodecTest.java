/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datastax.oss.driver.internal.core.type.codec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.protocol.internal.util.Bytes;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.StandardCharsets;
import org.junit.Test;

public class TextCodecTest extends CodecTestBase<String> {

  public TextCodecTest() {
    // We will test edge cases of ASCII in AsciiCodecTest
    this.codec = TypeCodecs.TEXT;
  }

  @Test
  public void should_encode() {
    assertThat(encode("hello")).isEqualTo("0x68656c6c6f");
    assertThat(encode(null)).isNull();
  }

  @Test
  public void should_decode() {
    assertThat(decode("0x68656c6c6f")).isEqualTo("hello");
    assertThat(decode("0x")).isEmpty();
    assertThat(decode(null)).isNull();
  }

  @Test
  public void should_decode_replacement_character() {
    assertThat(decode("0x61efbfbd62")).isEqualTo("a\ufffdb");
  }

  @Test
  public void should_decode_part_of_array() {
    ByteBuffer bytes = Bytes.fromHexString("0xffff68656c6c6fff");
    bytes.position(1);
    ByteBuffer slice = bytes.slice();
    slice.position(1).limit(6);
    assertThat(slice.arrayOffset()).isEqualTo(1);
    assertThat(codec.decode(slice, ProtocolVersion.DEFAULT)).isEqualTo("hello");
    assertThat(slice.position()).isEqualTo(1);
    assertThat(slice.limit()).isEqualTo(6);
  }

  @Test
  public void should_fail_to_decode_malformed_input() {
    // Invalid byte, truncated sequence, overlong encoding, and encoded surrogate
    for (String malformed : new String[] {"0x61ff62", "0x61e4b8", "0xc080", "0xeda080"}) {
      assertThatThrownBy(() -> decode(malformed))
          .as(malformed)
          .isInstanceOf(IllegalArgumentException.class)
          .hasCauseInstanceOf(CharacterCodingException.class);
    }
  }

  @Test
  public void should_fail_to_decode_malformed_input_with_custom_replacement() {
    Charset charset =
        new Charset("X-CUSTOM-REPLACEMENT", null) {
          @Override
          public boolean contains(Charset other) {
            return StandardCharsets.UTF_8.contains(other);
          }

          @Override
          public CharsetDecoder newDecoder() {
            return StandardCharsets.UTF_8.newDecoder().replaceWith("?");
          }

          @Override
          public CharsetEncoder newEncoder() {
            return StandardCharsets.UTF_8.newEncoder();
          }
        };
    codec = new StringCodec(DataTypes.TEXT, charset);
    assertThatThrownBy(() -> decode("0x61ff62"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasCauseInstanceOf(CharacterCodingException.class);
  }

  @Test
  public void should_format() {
    assertThat(format("hello")).isEqualTo("'hello'");
    assertThat(format(null)).isEqualTo("NULL");
  }

  @Test
  public void should_parse() {
    assertThat(parse("'hello'")).isEqualTo("hello");
    assertThat(parse("NULL")).isNull();
    assertThat(parse("null")).isNull();
    assertThat(parse("")).isNull();
    assertThat(parse(null)).isNull();
  }

  @Test(expected = IllegalArgumentException.class)
  public void should_fail_to_parse_invalid_input() {
    parse("not a string");
  }

  @Test
  public void should_accept_generic_type() {
    assertThat(codec.accepts(GenericType.of(String.class))).isTrue();
    assertThat(codec.accepts(GenericType.of(Integer.class))).isFalse();
  }

  @Test
  public void should_accept_raw_type() {
    assertThat(codec.accepts(String.class)).isTrue();
    assertThat(codec.accepts(Integer.class)).isFalse();
  }

  @Test
  public void should_accept_object() {
    assertThat(codec.accepts("hello")).isTrue();
    assertThat(codec.accepts(Integer.MIN_VALUE)).isFalse();
  }
}
