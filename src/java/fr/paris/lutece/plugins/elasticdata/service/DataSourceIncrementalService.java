/*
 * Copyright (c) 2002-2021, City of Paris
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
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import org.json.JSONArray;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import fr.paris.lutece.plugins.elasticdata.business.DataObject;
import fr.paris.lutece.plugins.elasticdata.business.DataSource;
import fr.paris.lutece.plugins.elasticdata.business.IndexerAction;
import fr.paris.lutece.plugins.elasticdata.business.IndexerActionHome;
import fr.paris.lutece.plugins.libraryelastic.business.bulk.BulkRequest;
import fr.paris.lutece.plugins.libraryelastic.business.bulk.IndexSubRequest;
import fr.paris.lutece.plugins.libraryelastic.util.Elastic;
import fr.paris.lutece.plugins.libraryelastic.util.ElasticClientException;
import fr.paris.lutece.util.httpaccess.InvalidResponseStatus;
import fr.paris.lutece.portal.service.util.RepeatedErrorLog;
import fr.paris.lutece.util.sql.TransactionManager;
import jakarta.enterprise.concurrent.ManagedThreadFactory;
import jakarta.enterprise.inject.spi.CDI;

public final class DataSourceIncrementalService
{
    private static final Logger LOGGER = LogManager.getLogger( );
    private static final RepeatedErrorLog REPEATED_ERRORS = new RepeatedErrorLog( LOGGER );
    private static final String KEY_SEPARATOR = " : ";
    private static final String ERROR_DOCUMENT_MISSING = "document_missing_exception";

    /** The keys of the current failures of each data source */
    private static final Map<String, Set<String>> CURRENT_KEYS = new ConcurrentHashMap<>( );
	private static ManagedThreadFactory _threadFactory = CDI.current( ).select( ManagedThreadFactory.class ).get( );
    // Striped locks of the queue: the tasks of one resource (the CREATE and UPDATE events of one submission) are queued one after the other on an instance
    private static final int TASK_LOCKS_COUNT = 64;
    private static final int QUEUE_ATTEMPTS = 3;
    private static final String KEY_QUEUE = "elasticdata.queue";
    private static final Object [ ] TASK_LOCKS = createTaskLocks( );

    private DataSourceIncrementalService( )
    {

    }

    /**
     * Insert Incremental data sources
     * 
     * @return The logs of the process
     */
    public static String processIncrementalIndexing( )
    {
        StringBuilder builder = new StringBuilder( );
        for ( DataSource dataSource : DataSourceService.getDataSources( ) )
        {
            try
            {
                processIncrementalIndexing( dataSource );
                indexingDone( dataSource );
            }
            catch( ElasticClientException | RuntimeException e )
            {
                indexingFailed( dataSource, e );
                builder.append( DataSourceService.MESSAGE_ERROR );
            }
            builder.append( dataSource.getIndexingStatus( ).getSbLogs( ).toString( ) ).append( "\n" );

        }
        return builder.toString( );
    }

    /**
     * Logs the failure of the incremental indexing of a data source: the daemon meets it again at each run as long as its cause lasts
     *
     * @param dataSource
     *            the data source
     * @param e
     *            the failure
     */
    static void indexingFailed( DataSource dataSource, Exception e )
    {
        String strReason = DataSourceService.getReason( e );
        String strKey = dataSource.getId( ) + KEY_SEPARATOR + strReason;
        CURRENT_KEYS.computeIfAbsent( dataSource.getId( ), key -> ConcurrentHashMap.newKeySet( ) ).add( strKey );
        LOGGER.debug( "Failed incremental indexing of the data source '{}'", dataSource.getId( ), e );
        String strMessage = "The incremental indexing of the data source '" + dataSource.getId( ) + "' failed (" + strReason
                + "), its actions stay in the queue for the next run";
        if ( e instanceof RuntimeException )
        {
            // not an answer of Elasticsearch: the stack is needed
            REPEATED_ERRORS.errorWithoutMessages( strKey, strMessage, e );
        }
        else
        {
            REPEATED_ERRORS.errorWithoutException( strKey, strMessage, e );
        }
    }

    /**
     * Tells that the incremental indexing of a data source succeeded
     *
     * @param dataSource
     *            the data source
     */
    static void indexingDone( DataSource dataSource )
    {
        Set<String> setKeys = CURRENT_KEYS.remove( dataSource.getId( ) );

        if ( setKeys != null )
        {
            long lCount = setKeys.stream( ).mapToLong( REPEATED_ERRORS::end ).sum( );
            LOGGER.info( "The incremental indexing of the data source '{}' works again after {} failed run(s) on this instance, the pending actions are done",
                    dataSource.getId( ), lCount );
        }
    }

    /**
     * Insert Incremental data source
     * 
     * @param dataSource
     *            the data source
     */
    public static void processAsynchronouslyIncrementalIndexing( DataSource dataSource )
    {
        if ( dataSource.getIndexingStatus( ).getIsRunning( ).compareAndSet( false, true ) )
        {
        	Thread thread = _threadFactory.newThread( ( ) -> 
            {
                try
                {
                    processIncrementalIndexing( dataSource );
                    indexingDone( dataSource );
                }
                catch( ElasticClientException | RuntimeException e )
                {
                    dataSource.getIndexingStatus( ).getSbLogs( ).append( DataSourceService.MESSAGE_ERROR );
                    indexingFailed( dataSource, e );
                }
                finally
                {
                    dataSource.getIndexingStatus( ).getIsRunning( ).set( false );
                }
            } );
        	thread.start( );
        }

    }

    /**
     * process the incremental indexing of a data source
     * 
     * @param dataSource
     *            the data source
     * 
     * @throws ElasticClientException
     *             If an error occurs accessing to ElasticSearch
     * 
     */
    public static void processIncrementalIndexing( DataSource dataSource ) throws ElasticClientException
    {
        dataSource.getIndexingStatus( ).reset( );
        int nCount = 0;
        int [ ] taskList = {
                IndexerAction.TASK_CREATE, IndexerAction.TASK_MODIFY, IndexerAction.TASK_DELETE
        };
        long timeBegin = System.currentTimeMillis( );
        ElasticClientException failure = null;
        for ( int nTask : taskList )
        {
            try
            {
                nCount += processIncrementalIndexing( dataSource, IndexerActionHome.getIdResourceIndexerActionsList( dataSource.getId( ), nTask ), nTask );
            }
            catch( ElasticClientException e )
            {
                // the next tasks are done all the same: a refused update must not keep the documents of the deleted resources
                LOGGER.debug( "Failed task {} of the data source '{}'", nTask, dataSource.getId( ), e );
                failure = failure == null ? e : failure;
            }
        }
        if ( failure != null )
        {
            throw failure;
        }
        dataSource.getIndexingStatus( ).getSbLogs( ).append( "Number of documents processed by the incremental service from the Data Source '" )
                .append( dataSource.getName( ) ).append( "' : " ).append( nCount );
        dataSource.getIndexingStatus( ).getSbLogs( ).append( " (duration : " ).append( System.currentTimeMillis( ) - timeBegin ).append( "ms)\n" );
    }

    /**
     * Process incremental indexing of a data source according to the task
     * 
     * @param dataSource
     *            the datasource
     * @param listIdResource
     *            the list of resource id
     * @param nIdTask
     *            the task id
     * @throws ElasticClientException
     *             If an error occurs accessing to ElasticSearch
     * @return the total count of documents processed
     */

    public static int processIncrementalIndexing( DataSource dataSource, List<String> listIdResource, int nIdTask ) throws ElasticClientException
    {

        Elastic elastic = DataSourceService.getElastic( );
        int nCount = 0;

        if ( elastic != null && listIdResource != null && !listIdResource.isEmpty( ) )
        {
            switch( nIdTask )
            {
                case IndexerAction.TASK_CREATE:
                    nCount += insertObjects( elastic, dataSource, dataSource.getDataObjectsIterator( listIdResource ) );
                    break;
                case IndexerAction.TASK_MODIFY:
                    nCount += updateObjects( elastic, dataSource, dataSource.getDataObjectsIterator( listIdResource ) );
                    break;
                case IndexerAction.TASK_DELETE:
                    nCount += deleteByQuery( dataSource, listIdResource );
                    break;
                default:// do nothing
            }
        }
        return nCount;
    }

    /**
     * Insert a list of object in bulk mode
     * 
     * @param elastic
     *            The Elastic Server
     * @param dataSource
     *            The data source
     * @param iterateDataObjects
     *            The iterator of objects
     * @throws ElasticClientException
     *             If a problem occurs connecting the server
     * @return the number of documents posted
     */
    public static int insertObjects( Elastic elastic, DataSource dataSource, Iterator<DataObject> iterateDataObjects ) throws ElasticClientException
    {
        Map<String, Integer> mapActions = getActionsBeforeReading( dataSource, IndexerAction.TASK_CREATE );
        List<DataObject> listBatch = new ArrayList<>( );
        int nCount = 0;
        BulkRequest br;
        List<String> listIdResource = new ArrayList<>( );
        while ( iterateDataObjects.hasNext( ) )
        {
            DataObject dataObject = iterateDataObjects.next( );
            listIdResource.add( dataObject.getId( ) );
            listBatch.add( dataObject );
            nCount++;
            if ( ( listBatch.size( ) == dataSource.getBatchSize( ) ) || !iterateDataObjects.hasNext( ) )
            {
                DataSourceService.completeDataObjectWithFullData( dataSource, listBatch );
                br = new BulkRequest( );
                for ( DataObject batchObject : listBatch )
                {
                    br.addAction( new IndexSubRequest( batchObject.getId( ) ), batchObject );
                }
                if ( elastic == null )
                {
                    elastic = DataSourceService.getElastic( );
                }

                try
                {
                    TransactionManager.beginTransaction( DataSourceUtils.getPlugin( ) );
                    BulkResult result = BulkResult.read( elastic.createByBulk( dataSource.getTargetIndexName( ), br ) );
                    result.logRefusals( dataSource );

                    // the resource of a refused document keeps its action: the resources and the documents of the batch are in the same order
                    List<String> listIndexed = new ArrayList<>( );
                    for ( int i = 0; i < listBatch.size( ); i++ )
                    {
                        if ( !result.getRefusedDocuments( ).contains( listBatch.get( i ).getId( ) ) )
                        {
                            listIndexed.add( listIdResource.get( i ) );
                        }
                    }
                    nCount -= listBatch.size( ) - listIndexed.size( );
                    removeActions( mapActions, listIndexed );
                    listIdResource.clear( );
                    listBatch.clear( );

                    TransactionManager.commitTransaction( DataSourceUtils.getPlugin( ) );
                }
                catch( ElasticClientException e )
                {
                    TransactionManager.rollBack( DataSourceUtils.getPlugin( ) );
                    throw new ElasticClientException( "ElasticData createByBulk error", e );
                }
            }
            DataSourceService.updateIndexingStatus( dataSource, nCount );
        }
        LOGGER.debug( "ElasticData indexing : completed for {} documents of DataSource: {}", nCount, dataSource.getName( ) );

        return nCount;
    }

    /**
     * update a list of object
     * 
     * @param elastic
     *            The Elastic Server
     * @param dataSource
     *            The data source
     * @param iterateDataObjects
     *            The iterator of objects
     * @throws ElasticClientException
     *             If a problem occurs connecting the server
     * @return the number of documents posted
     */
    public static int updateObjects( Elastic elastic, DataSource dataSource, Iterator<DataObject> iterateDataObjects ) throws ElasticClientException
    {
        Map<String, Integer> mapActions = getActionsBeforeReading( dataSource, IndexerAction.TASK_MODIFY );
        List<DataObject> listBatch = new ArrayList<>( );
        List<String> listIdResource = new ArrayList<>( );
        int nCount = 0;
        if ( elastic == null )
        {
            elastic = DataSourceService.getElastic( );
        }

        while ( iterateDataObjects.hasNext( ) )
        {
            DataObject dataObject = iterateDataObjects.next( );
            // the identifier of the resource, before it is completed into the identifier of the document
            listIdResource.add( dataObject.getId( ) );
            listBatch.add( dataObject );
            if ( ( listBatch.size( ) == dataSource.getBatchSize( ) ) || !iterateDataObjects.hasNext( ) )
            {
                DataSourceService.completeDataObjectWithFullData( dataSource, listBatch );

                try
                {
                    TransactionManager.beginTransaction( DataSourceUtils.getPlugin( ) );
                    for ( DataObject batchObject : listBatch )
                    {
                        String strResponse = updateDocument( elastic, dataSource.getTargetIndexName( ), batchObject );
                        LOGGER.debug( "ElasticData : Response of the partial update : {} characters", ( ) -> StringUtils.length( strResponse ) );
                        nCount++;
                    }
                    removeActions( mapActions, listIdResource );
                    listIdResource.clear( );
                    listBatch.clear( );
                    TransactionManager.commitTransaction( DataSourceUtils.getPlugin( ) );
                }
                catch( ElasticClientException e )
                {
                    TransactionManager.rollBack( DataSourceUtils.getPlugin( ) );
                    throw new ElasticClientException( "ElasticData partialUpdate error", e );
                }
            }
            DataSourceService.updateIndexingStatus( dataSource, nCount );
        }
        LOGGER.debug( "ElasticData partial update indexing : completed for {} documents of DataSource '{}'", nCount, dataSource.getName( ) );
        return nCount;
    }

    /**
     * Update a document. When Elasticsearch does not have it, the whole object, already loaded, is indexed: otherwise the update would fail at each run.
     *
     * @param elastic
     *            The Elastic Server
     * @param strIndex
     *            The index
     * @param dataObject
     *            The object, with its full data
     * @return the response of Elasticsearch
     * @throws ElasticClientException
     *             If the update fails for another reason
     */
    private static String updateDocument( Elastic elastic, String strIndex, DataObject dataObject ) throws ElasticClientException
    {
        try
        {
            return elastic.partialUpdate( strIndex, dataObject.getId( ), dataObject );
        }
        catch( ElasticClientException e )
        {
            // a status 404 may also come from a missing index, which must not be created without its mappings
            InvalidResponseStatus refusal = ExceptionUtils.throwableOfType( e, InvalidResponseStatus.class );

            if ( refusal == null || !StringUtils.contains( refusal.getResponseBody( ), ERROR_DOCUMENT_MISSING ) )
            {
                throw e;
            }

            LOGGER.debug( "The document {} is missing in the index {}, it is indexed", dataObject.getId( ), strIndex );
            return elastic.create( strIndex, dataObject.getId( ), dataObject );
        }
    }

    /**
     * Delete a documents by Query
     * 
     * @param dataSource
     *            The data source
     * @param listIdResource
     *            The list of resource identifiers
     * @throws ElasticClientException
     *             Exception If an error occurs accessing to ElasticSearch
     */
    public static int deleteByQuery( DataSource dataSource, List<String> listIdResource ) throws ElasticClientException
    {
        Map<String, Integer> mapActions = getActionsBeforeReading( dataSource, IndexerAction.TASK_DELETE );
        try
        {
            TransactionManager.beginTransaction( DataSourceUtils.getPlugin( ) );
            Elastic elastic = DataSourceService.getElastic( );
            List<String> idDocumentList = listIdResource.stream( ).map( idDataObject -> DataSourceService.getIdDocument( dataSource.getId( ), idDataObject ) )
                    .collect( Collectors.toList( ) );
            elastic.deleteByQuery( dataSource.getTargetIndexName( ), "{\"query\" : { \"terms\" : {\"_id\" : " + new JSONArray( idDocumentList ) + "}}}" );
            removeActions( mapActions, listIdResource );
            TransactionManager.commitTransaction( DataSourceUtils.getPlugin( ) );
            int nSize = idDocumentList.size( );
            DataSourceService.updateIndexingStatus( dataSource, nSize );
            return nSize;
        }
        catch( ElasticClientException e )
        {
            TransactionManager.rollBack( DataSourceUtils.getPlugin( ) );
            throw new ElasticClientException( "ElasticData deleteByQuery error", e );
        }
    }

    /**
     * Get the actions queued before the data of the resources are read
     * 
     * @param dataSource
     *            The data source
     * @param nIdTask
     *            The task
     * @return the id of the action of each resource
     */
    private static Map<String, Integer> getActionsBeforeReading( DataSource dataSource, int nIdTask )
    {
        Map<String, Integer> mapActions = new HashMap<>( );
        for ( IndexerAction action : IndexerActionHome.getIndexerActionsList( dataSource.getId( ), nIdTask ) )
        {
            mapActions.put( action.getIdResource( ), action.getId( ) );
        }
        return mapActions;
    }

    /**
     * Remove the actions that are done, by their own id: a change queued since then has another action, because the data may have been read before it
     * 
     * @param mapActions
     *            the actions read before the data
     * @param listIdResource
     *            the resources indexed
     */
    private static void removeActions( Map<String, Integer> mapActions, List<String> listIdResource )
    {
        IndexerActionHome.removeByIds( listIdResource.stream( ).map( mapActions::get ).filter( Objects::nonNull ).toList( ) );
    }

    /**
     * Create incremental task. The queue holds a single action per resource and data source (unique key of the table): when an action is already queued,
     * possibly by another thread or another instance at the same time, the new task is merged into it.
     * 
     * @param strIdDataSource
     *            the datasource id
     * @param strIdResource
     *            the resource id
     * @param nIdTask
     *            the task id
     * 
     */
    public static void addTask( String strIdDataSource, String strIdResource, int nIdTask )
    {
        synchronized( getTaskLock( strIdDataSource, strIdResource ) )
        {
            queueTask( strIdDataSource, strIdResource, nIdTask );
        }
    }

    /**
     * Queue a task under the lock of its resource: create the action, or merge the task into the action already queued for the resource, possibly by
     * another instance at the same time (unique key of the table)
     * 
     * @param strIdDataSource
     *            the datasource id
     * @param strIdResource
     *            the resource id
     * @param nIdTask
     *            the task id
     */
    private static void queueTask( String strIdDataSource, String strIdResource, int nIdTask )
    {
        for ( int i = 0; i < QUEUE_ATTEMPTS; i++ )
        {
            IndexerAction indexerAction = IndexerActionHome.findByIdResource( strIdResource, strIdDataSource );
            boolean bQueued;

            if ( indexerAction == null )
            {
                indexerAction = new IndexerAction( );
                indexerAction.setIdDataSource( strIdDataSource );
                indexerAction.setIdResource( strIdResource );
                indexerAction.setIdTask( nIdTask );
                bQueued = IndexerActionHome.createIfAbsent( indexerAction );
            }
            else
            {
                bQueued = mergeTask( indexerAction, nIdTask );
            }

            if ( bQueued )
            {
                REPEATED_ERRORS.end( KEY_QUEUE );
                return;
            }
            // another instance queued or removed an action of this resource meanwhile: read the queue again
        }

        REPEATED_ERRORS.errorWithoutException( KEY_QUEUE, "The change of the resource " + strIdResource + " of the data source " + strIdDataSource
                + " is not queued: the index is not updated for it" );
    }

    /**
     * Create the striped locks of the queue
     * 
     * @return the locks
     */
    private static Object [ ] createTaskLocks( )
    {
        Object [ ] locks = new Object [ TASK_LOCKS_COUNT];
        for ( int i = 0; i < TASK_LOCKS_COUNT; i++ )
        {
            locks [i] = new Object( );
        }
        return locks;
    }

    /**
     * Get the lock of the queue for a resource of a data source
     * 
     * @param strIdDataSource
     *            the datasource id
     * @param strIdResource
     *            the resource id
     * @return the lock
     */
    private static Object getTaskLock( String strIdDataSource, String strIdResource )
    {
        return TASK_LOCKS [Math.floorMod( ( strIdDataSource + '/' + strIdResource ).hashCode( ), TASK_LOCKS_COUNT )];
    }

    /**
     * Merge a new task into the action already queued for the same resource: a deletion cancels a queued creation and replaces a queued modification,
     * a new change of a resource to index replaces the queued action, that an indexing in progress may be about to remove, any other task is already covered
     * 
     * @param indexerAction
     *            the queued action
     * @param nIdTask
     *            the new task id
     * @return false if another instance queued an action for this resource meanwhile: the task has to be merged into that one
     */
    private static boolean mergeTask( IndexerAction indexerAction, int nIdTask )
    {
        if ( indexerAction.getIdTask( ) == IndexerAction.TASK_DELETE )
        {
            return true;
        }

        IndexerActionHome.remove( indexerAction.getId( ) );
        if ( indexerAction.getIdTask( ) == IndexerAction.TASK_CREATE && nIdTask == IndexerAction.TASK_DELETE )
        {
            return true;
        }
        if ( nIdTask == IndexerAction.TASK_DELETE )
        {
            indexerAction.setIdTask( nIdTask );
        }
        return IndexerActionHome.createIfAbsent( indexerAction );
    }

    /**
     * Load the data of all the datasource indexerAction objects and returns them as a list
     * 
     * @param strIdDataSource
     *            the identifier of data source
     * @return The list which contains the data of all the indexerAction objects
     */
    public static List<IndexerAction> getIndexerAction( String strIdDataSource ) {
        return IndexerActionHome.getIndexerActionsList( strIdDataSource );
    }

}
