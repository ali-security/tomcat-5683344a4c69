/*
 *  Licensed to the Apache Software Foundation (ASF) under one or more
 *  contributor license agreements.  See the NOTICE file distributed with
 *  this work for additional information regarding copyright ownership.
 *  The ASF licenses this file to You under the Apache License, Version 2.0
 *  (the "License"); you may not use this file except in compliance with
 *  the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
package org.apache.coyote.ajp;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.CompletionHandler;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import org.junit.Assert;
import org.junit.Test;

import org.apache.catalina.Context;
import org.apache.catalina.startup.Tomcat;
import org.apache.tomcat.util.net.ApplicationBufferHandler;
import org.apache.tomcat.util.net.NioChannel;
import org.apache.tomcat.util.net.NioEndpoint;
import org.apache.tomcat.util.net.SSLSupport;
import org.apache.tomcat.util.net.SendfileDataBase;
import org.apache.tomcat.util.net.SendfileState;
import org.apache.tomcat.util.net.SocketBufferHandler;
import org.apache.tomcat.util.net.SocketWrapperBase;

public class TestAjpProcessor extends AjpBaseTest {

    /*
     * When a request is rejected before the request body is read, the body packet that the proxy has already sent must
     * not be processed as the start of a new AJP request.
     */
    @Test
    public void testUnreadBodyPacketAfterRejectedRequest() throws Exception {

        Tomcat tomcat = getTomcatInstance();

        // No file system docBase required
        Context ctx = getProgrammaticRootContext();

        RecordingServlet servlet = new RecordingServlet();
        Tomcat.addServlet(ctx, "recording", servlet);
        ctx.addServletMappingDecoded("/", "recording");

        tomcat.start();

        SimpleAjpClient ajpClient = new SimpleAjpClient();
        ajpClient.setPort(getPort());
        ajpClient.connect();

        /*
         * Build the body of the first body packet so that, if it is read as the next AJP message, it is a valid forward
         * request for /injected. The two byte chunk length (514 = 0x0202) is read as the message type (FORWARD_REQUEST)
         * and the method (GET) and the data that follows is read as the remainder of the forward request.
         */
        int bodyLength = 514;
        ajpClient.setMethod("GET");
        ajpClient.setUri("/injected");
        TesterAjpMessage injectedMessage = ajpClient.createForwardMessage();
        injectedMessage.end();
        byte[] injectedBuffer = injectedMessage.getBuffer();
        // Skip the 4 byte header, the message type and the method
        int injectedLength = injectedMessage.getLen() - 6;
        Assert.assertTrue(injectedLength <= bodyLength);
        byte[] body = new byte[bodyLength];
        System.arraycopy(injectedBuffer, 6, body, 0, injectedLength);

        // The request is rejected because of the invalid host name
        ajpClient.setMethod("POST");
        ajpClient.setUri("/rejected");
        TesterAjpMessage forwardMessage = ajpClient.createForwardMessage();
        forwardMessage.addHeader("Host", "invalid_host");
        forwardMessage.addHeader("Content-Length", Integer.toString(bodyLength));
        forwardMessage.end();

        TesterAjpMessage responseHeaders = ajpClient.sendMessage(forwardMessage, ajpClient.createBodyMessage(body));
        TestAbstractAjpProcessor.validateResponseHeaders(responseHeaders, 400, "400");
        // Response body
        ajpClient.readMessage();
        // End of response. The connection is not to be re-used.
        TesterAjpMessage endMessage = ajpClient.readMessage();
        Assert.assertEquals(0x05, endMessage.getByte());
        Assert.assertEquals(0x00, endMessage.getByte());

        // The connection should now be closed without any further messages
        try {
            ajpClient.readMessage();
            Assert.fail("Unexpected message received. The connection should have been closed");
        } catch (IOException expected) {
            // Expected
        }

        Assert.assertFalse("The unread body packet was processed as a request: " + servlet.getUris(),
                servlet.getUris().contains("/injected"));

        ajpClient.disconnect();
    }


    /*
     * A response body message that is only partially written by a non-blocking write is held in the non-blocking write
     * buffer. The flush message must not be written part way through that response body message.
     */
    @Test
    public void testFlushMessageAfterIncompleteNonBlockingWrite() throws Exception {
        TesterSocketWrapper socketWrapper = new TesterSocketWrapper(new byte[0]);
        TesterAjpProcessor processor = new TesterAjpProcessor(socketWrapper);

        byte[] bodyMessage = writeIncompleteBodyMessage(socketWrapper);

        processor.flush();

        validateControlMessageOrder(socketWrapper.getNetworkBytes(), bodyMessage, Constants.JK_AJP13_SEND_BODY_CHUNK);
    }


    /*
     * A response body message that is only partially written by a non-blocking write is held in the non-blocking write
     * buffer. The end response message must not be written part way through that response body message.
     */
    @Test
    public void testEndMessageAfterIncompleteNonBlockingWrite() throws Exception {
        TesterSocketWrapper socketWrapper = new TesterSocketWrapper(new byte[0]);
        TesterAjpProcessor processor = new TesterAjpProcessor(socketWrapper);

        byte[] bodyMessage = writeIncompleteBodyMessage(socketWrapper);

        processor.finishResponse();

        validateControlMessageOrder(socketWrapper.getNetworkBytes(), bodyMessage, Constants.JK_AJP13_END_RESPONSE);
    }


    /*
     * A response body message that is only partially written by a non-blocking write is held in the non-blocking write
     * buffer. The get body chunk message must not be written part way through that response body message.
     */
    @Test
    public void testGetBodyChunkMessageAfterIncompleteNonBlockingWrite() throws Exception {
        // Empty request body message from the web server so the read completes
        byte[] input = new byte[] { 0x12, 0x34, 0x00, 0x02, 0x00, 0x00 };
        TesterSocketWrapper socketWrapper = new TesterSocketWrapper(input);
        TesterAjpProcessor processor = new TesterAjpProcessor(socketWrapper);

        byte[] bodyMessage = writeIncompleteBodyMessage(socketWrapper);

        Assert.assertFalse(processor.refillReadBuffer(true));

        validateControlMessageOrder(socketWrapper.getNetworkBytes(), bodyMessage, Constants.JK_AJP13_GET_BODY_CHUNK);
    }


    /*
     * Writes a response body message using a non-blocking write while the network is unable to accept any data so the
     * message is split between the socket write buffer and the non-blocking write buffer.
     */
    private static byte[] writeIncompleteBodyMessage(TesterSocketWrapper socketWrapper) throws IOException {
        byte[] body = new byte[TesterSocketWrapper.WRITE_BUFFER_SIZE * 3];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) ('a' + (i % 26));
        }

        AjpMessage message = new AjpMessage(Constants.MAX_PACKET_SIZE);
        message.reset();
        message.appendByte(Constants.JK_AJP13_SEND_BODY_CHUNK);
        message.appendBytes(body, 0, body.length);
        message.end();
        byte[] bodyMessage = Arrays.copyOf(message.getBuffer(), message.getLen());

        socketWrapper.setNetworkBlocked(true);
        socketWrapper.write(false, bodyMessage, 0, bodyMessage.length);
        socketWrapper.flush(false);

        // Confirm the expected starting state
        Assert.assertEquals(0, socketWrapper.getNetworkBytes().length);
        Assert.assertTrue(socketWrapper.hasDataInNonBlockingWriteBuffer());

        return bodyMessage;
    }


    /*
     * The data written to the network must be the complete response body message followed by a single, complete control
     * message of the expected type.
     */
    private static void validateControlMessageOrder(byte[] network, byte[] bodyMessage, byte expectedType) {
        Assert.assertTrue(network.length > bodyMessage.length);
        Assert.assertArrayEquals("Response body message was corrupted by a control message", bodyMessage,
                Arrays.copyOf(network, bodyMessage.length));

        int pos = bodyMessage.length;
        Assert.assertEquals((byte) 'A', network[pos]);
        Assert.assertEquals((byte) 'B', network[pos + 1]);
        int len = ((network[pos + 2] & 0xFF) << 8) | (network[pos + 3] & 0xFF);
        Assert.assertEquals(network.length, pos + 4 + len);
        Assert.assertEquals(expectedType, network[pos + 4]);
    }


    private static final class TesterAjpProcessor extends AjpProcessor {

        TesterAjpProcessor(SocketWrapperBase<?> socketWrapper) {
            super(new AjpNioProtocol(), null);
            setSocketWrapper(socketWrapper);
        }
    }


    /*
     * Socket wrapper that writes to an in-memory network. Blocking writes always complete. Non-blocking writes do not
     * write any data while the network is blocked (e.g. because the client is not reading the response).
     */
    private static final class TesterSocketWrapper extends SocketWrapperBase<NioChannel> {

        static final int WRITE_BUFFER_SIZE = 1024;

        private final ByteArrayInputStream input;
        private final ByteArrayOutputStream network = new ByteArrayOutputStream();
        private volatile boolean networkBlocked = false;

        TesterSocketWrapper(byte[] input) {
            super(null, new NioEndpoint());
            this.input = new ByteArrayInputStream(input);
            socketBufferHandler = new SocketBufferHandler(Constants.MAX_PACKET_SIZE, WRITE_BUFFER_SIZE, false);
        }

        void setNetworkBlocked(boolean networkBlocked) {
            this.networkBlocked = networkBlocked;
        }

        byte[] getNetworkBytes() {
            return network.toByteArray();
        }

        boolean hasDataInNonBlockingWriteBuffer() {
            return !nonBlockingWriteBuffer.isEmpty();
        }

        @Override
        protected void doWrite(boolean block, ByteBuffer from) throws IOException {
            if (block || !networkBlocked) {
                while (from.hasRemaining()) {
                    network.write(from.get());
                }
            }
        }

        @Override
        protected boolean flushNonBlocking() throws IOException {
            if (!networkBlocked) {
                // All the data can be written
                flushBlocking();
            }
            return hasDataToWrite();
        }

        @Override
        public int read(boolean block, byte[] b, int off, int len) throws IOException {
            return input.read(b, off, len);
        }

        @Override
        public int read(boolean block, ByteBuffer to) throws IOException {
            int len = Math.min(to.remaining(), input.available());
            if (len == 0) {
                return -1;
            }
            byte[] b = new byte[len];
            len = input.read(b, 0, len);
            to.put(b, 0, len);
            return len;
        }

        @Override
        public boolean isReadyForRead() throws IOException {
            return input.available() > 0;
        }

        @Override
        public void setAppReadBufHandler(ApplicationBufferHandler handler) {
            // NO-OP
        }

        @Override
        protected void doClose() {
            // NO-OP
        }

        @Override
        public void registerReadInterest() {
            // NO-OP
        }

        @Override
        public void registerWriteInterest() {
            // NO-OP
        }

        @Override
        public SendfileDataBase createSendfileData(String filename, long pos, long length) {
            return null;
        }

        @Override
        public SendfileState processSendfile(SendfileDataBase sendfileData) {
            return SendfileState.ERROR;
        }

        @Override
        public void doClientAuth(SSLSupport sslSupport) throws IOException {
            // NO-OP
        }

        @Override
        public SSLSupport getSslSupport() {
            return null;
        }

        @Override
        protected <A> OperationState<A> newOperationState(boolean read, ByteBuffer[] buffers, int offset, int length,
                BlockingMode block, long timeout, TimeUnit unit, A attachment, CompletionCheck check,
                CompletionHandler<Long,? super A> handler, Semaphore semaphore,
                VectoredIOCompletionHandler<A> completion) {
            return null;
        }

        @Override
        protected void populateRemoteHost() {
            // NO-OP
        }

        @Override
        protected void populateRemoteAddr() {
            // NO-OP
        }

        @Override
        protected void populateRemotePort() {
            // NO-OP
        }

        @Override
        protected void populateLocalName() {
            // NO-OP
        }

        @Override
        protected void populateLocalAddr() {
            // NO-OP
        }

        @Override
        protected void populateLocalPort() {
            // NO-OP
        }
    }


    static final class RecordingServlet extends HttpServlet {

        private static final long serialVersionUID = 1L;

        private final List<String> uris = new CopyOnWriteArrayList<>();

        @Override
        protected void service(HttpServletRequest req, HttpServletResponse resp) throws IOException {
            uris.add(req.getRequestURI());
            resp.setContentType("text/plain");
            resp.getWriter().print("OK");
        }

        List<String> getUris() {
            return uris;
        }
    }

}
