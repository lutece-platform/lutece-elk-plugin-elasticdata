/*
 * Copyright (c) 2002-2026, City of Paris
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 *
 *  1. Redistributions of source code must retain the above copyright notice
 *     and the following disclaimer.
 *
 *  2. Redistributions in binary form must reproduce the above copyright notice
 *     and the following disclaimer in the documentation and/or other materials
 *     provided with the distribution.
 *
 *  3. Neither the name of 'Mairie de Paris' nor 'Lutece' nor the names of its
 *     contributors may be used to endorse or promote products derived from
 *     this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDERS OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 *
 * License 1.0
 */
package fr.paris.lutece.plugins.elasticdata.service;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import fr.paris.lutece.util.httpaccess.InvalidResponseStatus;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import fr.paris.lutece.plugins.elasticdata.business.IndexerAction;
import fr.paris.lutece.plugins.elasticdata.business.IndexerActionHome;
import fr.paris.lutece.plugins.elasticdata.business.mock.MockDataSource;
import fr.paris.lutece.plugins.libraryelastic.business.bulk.BulkRequest;
import fr.paris.lutece.plugins.libraryelastic.util.Elastic;
import fr.paris.lutece.plugins.libraryelastic.util.ElasticClientException;
import fr.paris.lutece.test.LuteceTestCase;

/**
 * Tests of the queue of the incremental indexing
 */
public class DataSourceIncrementalServiceTest extends LuteceTestCase
{
    private static final String DATA_SOURCE = "testIncrementalDataSource";
    private static final String RESOURCE = "42";
    private static final String SERVER_URL = "http://localhost:1";
    private static final int THREADS = 8;
    private static final int ROUNDS = 20;

    /**
     * Removes the actions queued by the tests
     */
    @AfterEach
    protected void removeActions( )
    {
        for ( IndexerAction action : IndexerActionHome.getIndexerActionsList( DATA_SOURCE ) )
        {
            IndexerActionHome.remove( action.getId( ) );
        }
    }

    /**
     * A resource created and updated at the same time on several threads or instances (the CREATE and UPDATE events of one front office submission) is
     * queued once: the queue holds a single action per resource and data source
     *
     * @throws Exception
     *             if a thread fails
     */
    @Test
    public void testConcurrentAddTaskQueuesOneAction( ) throws Exception
    {
        ExecutorService executor = Executors.newFixedThreadPool( THREADS );
        try
        {
            for ( int nRound = 0; nRound < ROUNDS; nRound++ )
            {
                removeActions( );
                CyclicBarrier barrier = new CyclicBarrier( THREADS );
                List<Future<?>> listFutures = new ArrayList<>( );
                for ( int i = 0; i < THREADS; i++ )
                {
                    listFutures.add( executor.submit( ( ) -> {
                        barrier.await( 10, TimeUnit.SECONDS );
                        DataSourceIncrementalService.addTask( DATA_SOURCE, RESOURCE, IndexerAction.TASK_CREATE );
                        return null;
                    } ) );
                }
                for ( Future<?> future : listFutures )
                {
                    future.get( 30, TimeUnit.SECONDS );
                }
                assertEquals( 1, IndexerActionHome.getIndexerActionsList( DATA_SOURCE ).size( ), "round " + nRound );
            }
        }
        finally
        {
            executor.shutdownNow( );
        }
    }

    /**
     * Another instance queuing the same resource at the same time (out of reach of the lock of this instance) is stopped by the unique key of the table:
     * the second insertion is refused without error and the queue holds a single action
     */
    @Test
    public void testUniqueKeyRefusesSecondAction( )
    {
        assertTrue( IndexerActionHome.createIfAbsent( newAction( IndexerAction.TASK_CREATE ) ) );
        assertFalse( IndexerActionHome.createIfAbsent( newAction( IndexerAction.TASK_MODIFY ) ) );
        assertEquals( 1, IndexerActionHome.getIndexerActionsList( DATA_SOURCE ).size( ) );
    }

    /**
     * Builds an action of the test resource
     *
     * @param nIdTask
     *            the task id
     * @return the action
     */
    private static IndexerAction newAction( int nIdTask )
    {
        IndexerAction action = new IndexerAction( );
        action.setIdDataSource( DATA_SOURCE );
        action.setIdResource( RESOURCE );
        action.setIdTask( nIdTask );
        return action;
    }

    /**
     * A deletion queued after a creation of the same resource cancels it, and a deletion queued after a modification replaces it
     */
    @Test
    public void testDeleteAfterCreateOrModify( )
    {
        DataSourceIncrementalService.addTask( DATA_SOURCE, RESOURCE, IndexerAction.TASK_CREATE );
        DataSourceIncrementalService.addTask( DATA_SOURCE, RESOURCE, IndexerAction.TASK_DELETE );
        List<IndexerAction> listActions = IndexerActionHome.getIndexerActionsList( DATA_SOURCE );
        assertEquals( 1, listActions.size( ), "the resource may already be in the index: its deletion is kept" );
        assertEquals( IndexerAction.TASK_DELETE, listActions.get( 0 ).getIdTask( ) );

        removeActions( );
        DataSourceIncrementalService.addTask( DATA_SOURCE, RESOURCE, IndexerAction.TASK_MODIFY );
        DataSourceIncrementalService.addTask( DATA_SOURCE, RESOURCE, IndexerAction.TASK_DELETE );
        listActions = IndexerActionHome.getIndexerActionsList( DATA_SOURCE );
        assertEquals( 1, listActions.size( ) );
        assertEquals( IndexerAction.TASK_DELETE, listActions.get( 0 ).getIdTask( ) );
    }

    /**
     * The actions of the updated documents leave the queue once Elasticsearch has them: otherwise each run of the daemon sends all of them again
     *
     * @throws ElasticClientException
     *             if the update fails
     */
    @Test
    public void testUpdatedResourcesLeaveTheQueue( ) throws ElasticClientException
    {
        MockDataSource dataSource = queueModifications( );
        List<String> listSent = new ArrayList<>( );

        DataSourceIncrementalService.updateObjects( new Elastic( SERVER_URL )
        {
            @Override
            public String partialUpdate( String strIndex, String strId, Object object )
            {
                listSent.add( strId );
                return "{}";
            }
        }, dataSource, dataSource.getDataObjects( dataSource.getIdDataObjects( ) ).iterator( ) );

        assertEquals( dataSource.getIdDataObjects( ).size( ), listSent.size( ) );
        assertTrue( IndexerActionHome.getIndexerActionsList( DATA_SOURCE ).isEmpty( ) );
    }

    /**
     * A resource deleted while its update is sent: the deletion stays in the queue, otherwise its document would stay in Elasticsearch
     *
     * @throws ElasticClientException
     *             if the update fails
     */
    @Test
    public void testDeletionQueuedDuringTheUpdateStaysInTheQueue( ) throws ElasticClientException
    {
        MockDataSource dataSource = queueModifications( );
        String strDeleted = dataSource.getIdDataObjects( ).get( 0 );

        DataSourceIncrementalService.updateObjects( new Elastic( SERVER_URL )
        {
            @Override
            public String partialUpdate( String strIndex, String strId, Object object )
            {
                DataSourceIncrementalService.addTask( DATA_SOURCE, strDeleted, IndexerAction.TASK_DELETE );
                return "{}";
            }
        }, dataSource, dataSource.getDataObjects( dataSource.getIdDataObjects( ) ).iterator( ) );

        List<IndexerAction> listActions = IndexerActionHome.getIndexerActionsList( DATA_SOURCE );
        assertEquals( 1, listActions.size( ) );
        assertEquals( strDeleted, listActions.get( 0 ).getIdResource( ) );
        assertEquals( IndexerAction.TASK_DELETE, listActions.get( 0 ).getIdTask( ) );
    }

    /**
     * A resource changed again while its update is sent: its data were read before the change, the new action stays in the queue
     *
     * @throws ElasticClientException
     *             if the update fails
     */
    @Test
    public void testChangeQueuedDuringTheUpdateStaysInTheQueue( ) throws ElasticClientException
    {
        MockDataSource dataSource = queueModifications( );
        String strChanged = dataSource.getIdDataObjects( ).get( 0 );

        DataSourceIncrementalService.updateObjects( new Elastic( SERVER_URL )
        {
            @Override
            public String partialUpdate( String strIndex, String strId, Object object )
            {
                DataSourceIncrementalService.addTask( DATA_SOURCE, strChanged, IndexerAction.TASK_MODIFY );
                return "{}";
            }
        }, dataSource, dataSource.getDataObjects( dataSource.getIdDataObjects( ) ).iterator( ) );

        List<IndexerAction> listActions = IndexerActionHome.getIndexerActionsList( DATA_SOURCE );
        assertEquals( 1, listActions.size( ) );
        assertEquals( strChanged, listActions.get( 0 ).getIdResource( ) );
    }

    /**
     * The actions stay in the queue when Elasticsearch does not answer: the next run does them
     */
    @Test
    public void testFailedUpdatesStayInTheQueue( )
    {
        MockDataSource dataSource = queueModifications( );

        assertThrows( ElasticClientException.class, ( ) -> DataSourceIncrementalService.updateObjects( new Elastic( SERVER_URL )
        {
            @Override
            public String partialUpdate( String strIndex, String strId, Object object ) throws ElasticClientException
            {
                throw new ElasticClientException( "test", null );
            }
        }, dataSource, dataSource.getDataObjects( dataSource.getIdDataObjects( ) ).iterator( ) ) );

        assertEquals( dataSource.getIdDataObjects( ).size( ), IndexerActionHome.getIndexerActionsList( DATA_SOURCE ).size( ) );
    }

    /**
     * A document missing in the index is indexed whole, the other updates and the queue go on
     *
     * @throws ElasticClientException
     *             if the update fails
     */
    @Test
    public void testMissingDocumentIsIndexed( ) throws ElasticClientException
    {
        MockDataSource dataSource = queueModifications( );
        List<String> listCreated = new ArrayList<>( );

        DataSourceIncrementalService.updateObjects( refusingElastic( "{\"error\":{\"type\":\"document_missing_exception\"},\"status\":404}", listCreated ),
                dataSource, dataSource.getDataObjects( dataSource.getIdDataObjects( ) ).iterator( ) );

        assertEquals( dataSource.getIdDataObjects( ).size( ), listCreated.size( ) );
        assertTrue( IndexerActionHome.getIndexerActionsList( DATA_SOURCE ).isEmpty( ) );
    }

    /**
     * A missing index is a failure: writing in it would create it without its mappings
     */
    @Test
    public void testMissingIndexIsAFailure( )
    {
        MockDataSource dataSource = queueModifications( );
        List<String> listCreated = new ArrayList<>( );

        assertThrows( ElasticClientException.class,
                ( ) -> DataSourceIncrementalService.updateObjects(
                        refusingElastic( "{\"error\":{\"type\":\"index_not_found_exception\"},\"status\":404}", listCreated ), dataSource,
                        dataSource.getDataObjects( dataSource.getIdDataObjects( ) ).iterator( ) ) );

        assertTrue( listCreated.isEmpty( ) );
        assertEquals( dataSource.getIdDataObjects( ).size( ), IndexerActionHome.getIndexerActionsList( DATA_SOURCE ).size( ) );
    }

    /**
     * Elasticsearch answers 200 to a bulk request even when it refuses a document: this one keeps its action
     *
     * @throws ElasticClientException
     *             if the request fails
     */
    @Test
    public void testDocumentRefusedByABulkRequestStaysInTheQueue( ) throws ElasticClientException
    {
        MockDataSource dataSource = new MockDataSource( );
        dataSource.setId( DATA_SOURCE );
        for ( String strId : dataSource.getIdDataObjects( ) )
        {
            DataSourceIncrementalService.addTask( DATA_SOURCE, strId, IndexerAction.TASK_CREATE );
        }
        String strRefused = dataSource.getIdDataObjects( ).get( 0 );
        String strDocument = DataSourceService.getIdDocument( DATA_SOURCE, strRefused );

        int nCount = DataSourceIncrementalService.insertObjects( new Elastic( SERVER_URL )
        {
            @Override
            public String createByBulk( String strIndex, BulkRequest bulkRequest )
            {
                return "{\"errors\":true,\"items\":[{\"index\":{\"_id\":\"" + strDocument
                        + "\",\"status\":400,\"error\":{\"type\":\"document_parsing_exception\"}}},{\"index\":{\"_id\":\"other\",\"status\":201}}]}";
            }
        }, dataSource, dataSource.getDataObjects( dataSource.getIdDataObjects( ) ).iterator( ) );

        List<IndexerAction> listActions = IndexerActionHome.getIndexerActionsList( DATA_SOURCE );
        assertEquals( 1, listActions.size( ) );
        assertEquals( strRefused, listActions.get( 0 ).getIdResource( ) );
        assertEquals( dataSource.getIdDataObjects( ).size( ) - 1, nCount );
    }

    private static Elastic refusingElastic( String strBody, List<String> listCreated )
    {
        return new Elastic( SERVER_URL )
        {
            @Override
            public String partialUpdate( String strIndex, String strId, Object object ) throws ElasticClientException
            {
                throw new ElasticClientException( "test", new InvalidResponseStatus( "test", 404, strBody, null ) );
            }

            @Override
            public String create( String strIndex, String strId, Object object )
            {
                listCreated.add( strId );
                return "{}";
            }
        };
    }

    private static MockDataSource queueModifications( )
    {
        MockDataSource dataSource = new MockDataSource( );
        dataSource.setId( DATA_SOURCE );

        for ( String strId : dataSource.getIdDataObjects( ) )
        {
            DataSourceIncrementalService.addTask( DATA_SOURCE, strId, IndexerAction.TASK_MODIFY );
        }

        return dataSource;
    }
}
