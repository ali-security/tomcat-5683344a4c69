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
package org.apache.coyote;

import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import org.apache.coyote.http11.Http11NioProtocol;
import org.apache.coyote.http11.Http11Processor;

public class TestAsyncStateMachine {

    private final Http11Processor processor = new Http11Processor(new Http11NioProtocol(), null);


    @Before
    public void setupTest() {
        // The tests simulate processing on a container thread
        processor.getRequest().setRequestThread();
    }


    @Test
    public void testNotAsyncIsNotAsyncError() {
        Assert.assertFalse(isAsyncError());
    }


    @Test
    public void testErrorAfterAsyncStartedIsAsyncError() {
        processor.action(ActionCode.ASYNC_START, new TesterAsyncContextCallback());
        // Container thread exits service()
        processor.action(ActionCode.ASYNC_POST_PROCESS, null);

        processor.action(ActionCode.ASYNC_ERROR, null);

        Assert.assertTrue(isAsyncError());
    }


    @Test
    public void testErrorOnContainerThreadAfterStartAsyncIsAsyncError() {
        TesterAsyncContextCallback asyncCtxt = new TesterAsyncContextCallback();

        processor.action(ActionCode.ASYNC_START, asyncCtxt);
        /*
         * Error (e.g. an I/O error) on the container thread before the container thread has exited service(). This
         * moves the state machine to MUST_ERROR which must be reported as an async error else the error handling in
         * AsyncContextImpl.setErrorState() and Request.upgrade() is skipped.
         */
        processor.action(ActionCode.ASYNC_ERROR, null);

        Assert.assertTrue(isAsyncError());

        // AsyncContextImpl.setErrorState() completes the request if no listener called complete() or dispatch()
        processor.action(ActionCode.ASYNC_COMPLETE, null);
        Assert.assertFalse(isAsyncError());

        // Container thread exits service(). This must not trigger an IllegalStateException.
        processor.action(ActionCode.ASYNC_POST_PROCESS, null);

        AtomicBoolean result = new AtomicBoolean(true);
        processor.action(ActionCode.ASYNC_IS_ASYNC, result);
        Assert.assertFalse(result.get());
        Assert.assertTrue(asyncCtxt.isComplete());
    }


    private boolean isAsyncError() {
        AtomicBoolean result = new AtomicBoolean(false);
        processor.action(ActionCode.ASYNC_IS_ERROR, result);
        return result.get();
    }


    private static class TesterAsyncContextCallback implements AsyncContextCallback {

        private volatile boolean complete = false;

        @Override
        public void fireOnComplete() {
            complete = true;
        }

        @Override
        public boolean isAvailable() {
            return true;
        }

        @Override
        public void incrementInProgressAsyncCount() {
            // NO-OP
        }

        @Override
        public void decrementInProgressAsyncCount() {
            // NO-OP
        }

        boolean isComplete() {
            return complete;
        }
    }
}
