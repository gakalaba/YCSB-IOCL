/**
 * Copyright (c) 2026 YCSB contributors. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software distributed
 * under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES
 * OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package site.ycsb.db.iocl;

import site.ycsb.ByteArrayByteIterator;
import site.ycsb.ByteIterator;
import site.ycsb.DB;
import site.ycsb.DBException;
import site.ycsb.Status;
import site.ycsb.workloads.CoreWorkload;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.Vector;

/** One YCSB worker connection to the local IOCL adapter. */
public final class IOCLClient extends DB {
  private static final int GET = 1;
  private static final int PUT = 2;
  private static final int MAX_VALUE_BYTES = 65536;
  private static final byte[] EMPTY = new byte[0];

  private Socket socket;
  private DataInputStream input;
  private DataOutputStream output;
  private String field;

  @Override
  public void init() throws DBException {
    if (!"1".equals(getProperties().getProperty(CoreWorkload.FIELD_COUNT_PROPERTY))
        || !"usertable".equals(getProperties().getProperty(CoreWorkload.TABLENAME_PROPERTY, "usertable"))) {
      throw new DBException("The IOCL binding requires fieldcount=1 and table=usertable");
    }
    field = getProperties().getProperty(CoreWorkload.FIELD_NAME_PREFIX, "field") + "0";
    try {
      int port = Integer.parseInt(getProperties().getProperty("iocl.port", "9876"));
      int timeout = Integer.parseInt(getProperties().getProperty("iocl.timeoutms", "6000"));
      if (port < 1 || port > 65535 || timeout < 1) {
        throw new IllegalArgumentException("Invalid IOCL port or timeout");
      }
      socket = new Socket();
      socket.connect(new InetSocketAddress("127.0.0.1", port), timeout);
      socket.setSoTimeout(timeout);
      socket.setTcpNoDelay(true);
      input = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
      output = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
    } catch (IOException | IllegalArgumentException e) {
      closeAfterError();
      throw new DBException("Unable to connect to the local IOCL adapter", e);
    }
  }

  @Override
  public void cleanup() throws DBException {
    if (socket != null) {
      try {
        socket.close();
      } catch (IOException e) {
        throw new DBException("Unable to close the IOCL adapter connection", e);
      } finally {
        socket = null;
      }
    }
  }

  private void closeAfterError() {
    try {
      cleanup();
    } catch (DBException ignored) {
      // The original connection failure determines the operation status.
    }
  }

  private Status execute(int operation, String table, String key, byte[] value,
                         Set<String> fields, Map<String, ByteIterator> result) {
    if (!"usertable".equals(table) || !key.startsWith("user") || value.length > MAX_VALUE_BYTES) {
      return Status.BAD_REQUEST;
    }
    long numericKey;
    try {
      numericKey = Long.parseUnsignedLong(key.substring(4));
    } catch (NumberFormatException e) {
      return Status.BAD_REQUEST;
    }
    if (socket == null) {
      return Status.SERVICE_UNAVAILABLE;
    }
    try {
      output.writeByte(operation);
      output.writeLong(numericKey);
      output.writeInt(value.length);
      output.write(value);
      output.flush();

      int status = input.readUnsignedByte();
      int size = input.readInt();
      if (size < 0 || size > MAX_VALUE_BYTES || (size != 0 && (status != 0 || operation != GET))) {
        throw new IOException("Invalid IOCL reply length");
      }
      switch (status) {
      case 0:
        if (operation == GET) {
          byte[] data = new byte[size];
          input.readFully(data);
          if (fields == null || fields.contains(field)) {
            result.put(field, new ByteArrayByteIterator(data));
          }
        }
        return Status.OK;
      case 1:
        return Status.NOT_FOUND;
      case 2:
        return Status.ERROR;
      case 3:
        closeAfterError();
        return Status.SERVICE_UNAVAILABLE;
      default:
        throw new IOException("Invalid IOCL reply status");
      }
    } catch (IOException e) {
      closeAfterError();
      return Status.SERVICE_UNAVAILABLE;
    }
  }

  @Override
  public Status read(String table, String key, Set<String> fields, Map<String, ByteIterator> result) {
    return execute(GET, table, key, EMPTY, fields, result);
  }

  @Override
  public Status update(String table, String key, Map<String, ByteIterator> values) {
    ByteIterator value = values.get(field);
    if (values.size() != 1 || value == null || value.bytesLeft() > MAX_VALUE_BYTES) {
      return Status.BAD_REQUEST;
    }
    return execute(PUT, table, key, value.toArray(), null, null);
  }

  @Override
  public Status insert(String table, String key, Map<String, ByteIterator> values) {
    return update(table, key, values);
  }

  @Override
  public Status scan(String table, String startkey, int recordcount, Set<String> fields,
                     Vector<HashMap<String, ByteIterator>> result) {
    return Status.NOT_IMPLEMENTED;
  }

  @Override
  public Status delete(String table, String key) {
    return Status.NOT_IMPLEMENTED;
  }
}
