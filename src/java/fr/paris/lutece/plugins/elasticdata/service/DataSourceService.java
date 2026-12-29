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
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import fr.paris.lutece.plugins.elasticdata.business.DataObject;
import fr.paris.lutece.plugins.elasticdata.business.DataSource;
import fr.paris.lutece.plugins.elasticdata.business.IDataSourceExternalAttributesProvider;
import fr.paris.lutece.plugins.elasticdata.service.event.DataSourceIndexedEvent;
import fr.paris.lutece.plugins.libraryelastic.business.bulk.BulkRequest;
import fr.paris.lutece.plugins.libraryelastic.business.bulk.IndexSubRequest;
import fr.paris.lutece.plugins.libraryelastic.util.Elastic;
import fr.paris.lutece.plugins.libraryelastic.util.ElasticClientException;
import fr.paris.lutece.portal.service.event.AsyncEvents;
import fr.paris.lutece.portal.service.util.RepeatedErrorLog;
import fr.paris.lutece.util.httpaccess.InvalidResponseStatus;
import fr.paris.lutece.portal.service.util.AppPropertiesService;
import jakarta.enterprise.concurrent.ManagedThreadFactory;
import jakarta.enterprise.inject.spi.CDI;

/**
 * DataSourceService
 */
public final class DataSourceService
{
    private static final Logger LOGGER = LogManager.getLogger( );
    /** Text of the back office : the cause is in the application log */
    static final String MESSAGE_ERROR = "Indexing error, see the application log\n";
    private static final String PROPERTY_ELASTIC_SERVER_LOGIN = "elasticdata.elastic_server.login";
    private static final String PROPERTY_ELASTIC_SERVER_PWD = "elasticdata.elastic_server.pwd";
    private static final String PROPERTY_SHARED_INDEX = "elasticdata.shared_index";
    private static final String PROPERTY_ELASTIC_SERVER_URL = "elasticdata.elastic_server.url";

    private static final String DEFAULT_ELASTIC_SERVER_URL = "http://localhost:9200";
    private static final String SERVER_URL = AppPropertiesService.getProperty( PROPERTY_ELASTIC_SERVER_URL, DEFAULT_ELASTIC_SERVER_URL );
    private static final String SERVER_LOGIN = AppPropertiesService.getProperty( PROPERTY_ELASTIC_SERVER_LOGIN );
    private static final String SERVEUR_PWD = AppPropertiesService.getProperty( PROPERTY_ELASTIC_SERVER_PWD );

    private static Map<String, DataSource> _mapDataSources;
    
    private static ManagedThreadFactory _threadFactory = CDI.current( ).select( ManagedThreadFactory.class ).get( );

    /** Package constructor */
    DataSourceService( )
    {
    }

    /**
     * Gets all data sources found into Spring context files
     * 
     * @return The list
     */
    public static Collection<DataSource> getDataSources( )
    {
        synchronized( DataSourceService.class )
        {
            if ( _mapDataSources == null )
            {
                _mapDataSources = new HashMap<>( );
                CDI.current()
                .select( DataSource.class )
                .stream( )
                .forEach( source -> _mapDataSources.put( source.getId( ), source ) );
            }
        }
        return _mapDataSources.values( );
    }

    /**
     * Get a Data Source from its ID. The data sources are loaded at the first call, whichever method is called first.
     * 
     * @param strId
     *            The ID
     * @return The Data Source, or null if no data source has this ID
     */
    public static DataSource getDataSource( String strId )
    {
        getDataSources( );
        return _mapDataSources.get( strId );
    }

    /**
     * Insert data from a DataSource into Elastic Search
     *
     * @param dataSource
     *            The data source
     * @param bReset
     *            if the index should be reset before inserting
     * @throws ElasticClientException
     *             If an error occurs accessing to ElasticSearch
     */
    public static void processFullIndexing( DataSource dataSource, boolean bReset )
    {
    	// When running multiple instances, the only consequence is that data may be reindexed twice, but no data will be lost.
    	// Elastic ensures concurrent write access and guarantees data uniqueness.
        if ( dataSource.getIndexingStatus( ).getIsRunning( ).compareAndSet( false, true ) )
        {
        	Runnable task = ( ) -> process( dataSource, bReset );
            Thread thread = _threadFactory.newThread( task );
            thread.start( );
        }
    }

    /**
     * Get the reason of a failure for the logs: the status that Elasticsearch answered, or the classes of the exceptions. Their messages hold the URL.
     *
     * @param e
     *            the failure
     * @return the reason
     */
    static String getReason( Exception e )
    {
        InvalidResponseStatus refusal = ExceptionUtils.throwableOfType( e, InvalidResponseStatus.class );
        return refusal != null ? "status " + refusal.getResponseStatus( ) : RepeatedErrorLog.describe( e );
    }

    /**
     * Insert data from a DataSource into Elastic Search
     *
     * @param dataSource
     *            The data source
     * @param bReset
     *            if the index should be reset before inserting
     */
    private static void process( DataSource dataSource, boolean bReset )
    {
        long timeBegin = System.currentTimeMillis( );
        dataSource.getIndexingStatus( ).reset( );
        try
        {
            Elastic elastic = getElastic( );
            if ( bReset )
            {
                resetIndex( elastic, dataSource, AppPropertiesService.getPropertyBoolean( PROPERTY_SHARED_INDEX, false ) );
            }
            // Index the objects in bulk mode
            int nbDocsInsert = DataSourceIncrementalService.insertObjects( elastic, dataSource, dataSource.getDataObjectsIterator( ) );
            long timeEnd = System.currentTimeMillis( );
            dataSource.getIndexingStatus( ).getSbLogs( ).append( "Number of object inserted for Data Source '" ).append( dataSource.getName( ) )
                    .append( "' : " ).append( nbDocsInsert );
            dataSource.getIndexingStatus( ).getSbLogs( ).append( " (duration : " ).append( timeEnd - timeBegin ).append( "ms)\n" );

            AsyncEvents.fire( CDI.current( ).getBeanManager( ).getEvent( ), new DataSourceIndexedEvent( dataSource.getId( ) ) );
        }
        catch( ElasticClientException e )
        {
            dataSource.getIndexingStatus( ).getSbLogs( ).append( MESSAGE_ERROR );
            LOGGER.error( "The full indexing of the data source '{}' failed ({})", dataSource.getId( ), getReason( e ) );
            LOGGER.debug( "Failed full indexing of the data source '{}'", dataSource.getId( ), e );
        }
        catch( RuntimeException e )
        {
            // the data source could not read its objects
            dataSource.getIndexingStatus( ).getSbLogs( ).append( MESSAGE_ERROR );
            LOGGER.error( "The full indexing of the data source '{}' failed, its index is incomplete: start it again", dataSource.getId( ),
                    RepeatedErrorLog.withoutMessages( e ) );
        }
        finally
        {
            dataSource.getIndexingStatus( ).getIsRunning( ).set( false );
        }

    }

    /**
     * Empty the index of a data source before a full indexing. An index of this site alone is deleted and created again with the present mappings. When other
     * sites use the index, only the documents of this data source of this site are deleted, and the index keeps the mappings it cannot change.
     *
     * @param elastic
     *            The Elastic Server
     * @param dataSource
     *            The data source
     * @param bShared
     *            true if other sites may use the index
     * @throws ElasticClientException
     *             If an error occurs accessing to ElasticSearch
     */
    static void resetIndex( Elastic elastic, DataSource dataSource, boolean bShared ) throws ElasticClientException
    {
        String strIndex = dataSource.getTargetIndexName( );
        boolean bExists = elastic.isExists( strIndex );
        if ( bExists && bShared )
        {
            deleteDocumentsOfThisSite( elastic, dataSource );
            updateMappingsOfSharedIndex( elastic, dataSource );
            return;
        }
        if ( bExists )
        {
            elastic.deleteIndex( strIndex );
        }
        try
        {
            elastic.createMappings( strIndex, getMappings( dataSource ) );
        }
        catch( ElasticClientException e )
        {
            // two sites that start together both see a missing index
            if ( !bShared || !elastic.isExists( strIndex ) )
            {
                throw e;
            }
            updateMappingsOfSharedIndex( elastic, dataSource );
        }
    }

    /**
     * Add the mappings of a data source to an index used by other sites. When they are refused, the index keeps the previous ones.
     *
     * @param elastic
     *            The Elastic Server
     * @param dataSource
     *            The data source
     */
    private static void updateMappingsOfSharedIndex( Elastic elastic, DataSource dataSource )
    {
        try
        {
            elastic.updateMappings( dataSource.getTargetIndexName( ), getMappings( dataSource ) );
        }
        catch( ElasticClientException e )
        {
            LOGGER.warn( "The mappings of the data source '{}' cannot be updated in its shared index ({}): the documents are indexed with the previous ones, until the index is deleted and indexed again by every site", dataSource.getId( ),
                    getReason( e ) );
        }
    }

    /**
     * Delete all the documents of a data source written by this site: their identifiers start with the name of the site and the identifier of the data source
     *
     * @param elastic
     *            The Elastic Server
     * @param dataSource
     *            The data source
     * @throws ElasticClientException
     *             If an error occurs accessing to ElasticSearch
     */
    private static void deleteDocumentsOfThisSite( Elastic elastic, DataSource dataSource ) throws ElasticClientException
    {
        String strPrefix = getIdDocument( dataSource.getId( ), StringUtils.EMPTY );
        List<String> listIds = new ArrayList<>( );
        elastic.scanIds( dataSource.getTargetIndexName( ), "{\"match_all\":{}}", strId -> {
            if ( strId.startsWith( strPrefix ) )
            {
                listIds.add( strId );
            }
            if ( listIds.size( ) == DataSourceIncrementalService.MAX_DELETE_TERMS )
            {
                DataSourceIncrementalService.deleteDocumentsByIds( elastic, dataSource, listIds );
                listIds.clear( );
            }
            return true;
        } );
        if ( !listIds.isEmpty( ) )
        {
            DataSourceIncrementalService.deleteDocumentsByIds( elastic, dataSource, listIds );
        }
    }

    /**
     * Insert one dataObject from a DataSource into Elastic Search
     * 
     * @param dataSource
     *            The data source
     * @param dataObject
     *            The data object
     * @throws ElasticClientException
     *             If an error occurs accessing to ElasticSearch
     */
    public static void processIncrementalIndexing( DataSource dataSource, DataObject dataObject ) throws ElasticClientException
    {
        completeDataObjectWithFullData( dataSource, dataObject );

        Elastic elastic = getElastic( );
        elastic.create( dataSource.getTargetIndexName( ), ( dataObject.getId( ) != null ) ? dataObject.getId( ) : StringUtils.EMPTY, dataObject );

    }

    /**
     * Insert a dataObject from a DataSource into Elastic Search
     * 
     * @param sbLogs
     *            A log buffer
     * @param dataSource
     *            The data source
     * @param dataObject
     *            The collection of data object
     * @throws fr.paris.lutece.plugins.libraryelastic.util.ElasticClientException
     */
    public static void processIncrementalIndexing( StringBuilder sbLogs, DataSource dataSource, Collection<DataObject> dataObject )
            throws ElasticClientException
    {
        long timeBegin = System.currentTimeMillis( );
        Elastic elastic = getElastic( );
        // Index the objects in bulk mode
        int nbDocsInsert = insertObjects( elastic, dataSource, dataObject.iterator( ) );
        long timeEnd = System.currentTimeMillis( );
        sbLogs.append( "Number of object inserted for Data Source '" ).append( dataSource.getName( ) ).append( "' : " ).append( nbDocsInsert );
        sbLogs.append( " (duration : " ).append( timeEnd - timeBegin ).append( "ms)\n" );

    }

    /**
     * Partial Updates to Documents
     * 
     * @param dataSource
     *            The data source
     * @param strId
     *            The document id
     * @param object
     *            The object
     * @throws ElasticClientException
     *             Exception If an error occurs accessing to ElasticSearch
     */
    public static void partialUpdate( DataSource dataSource, String strId, Object object ) throws ElasticClientException
    {
        Elastic elastic = getElastic( );
        elastic.partialUpdate( dataSource.getTargetIndexName( ), getIdDocument( dataSource.getId( ), strId ), object );
    }

    /**
     * Delete a documents by Query
     * 
     * @param dataSource
     *            the data source
     * @param strQuery
     *            the query
     * @throws ElasticClientException
     *             Exception If an error occurs accessing to ElasticSearch
     */
    public static void deleteByQuery( DataSource dataSource, String strQuery ) throws ElasticClientException
    {
        Elastic elastic = getElastic( );
        elastic.deleteByQuery( dataSource.getTargetIndexName( ), strQuery );
    }

    /**
     * Delete a document based on its id in the index
     * 
     * @param dataSource
     *            The data source
     * @param strId
     *            The id
     * @throws ElasticClientException
     *             Exception If an error occurs accessing to ElasticSearch
     */
    public static void deleteById( DataSource dataSource, String strId ) throws ElasticClientException
    {
        Elastic elastic = getElastic( );
        elastic.deleteDocument( dataSource.getTargetIndexName( ), getIdDocument( dataSource.getId( ), strId ) );
    }

    /**
     * Insert All data sources
     * 
     * @param bReset
     *            Reset the index before inserting
     * @return The logs of the process
     * @throws ElasticClientException
     *             If an error occurs accessing to ElasticSearch
     */
    public static String insertDataAllDatasources( boolean bReset )
    {
        return insertDataAllDatasources( bReset, false );
    }

    /**
     * Insert All data sources
     * 
     * @param bReset
     *            Reset the index before inserting
     * @param bDaemon
     *            If called by a daemon
     * @return The logs of the process
     */
    public static String insertDataAllDatasources( boolean bReset, boolean bDaemon )
    {
        StringBuilder builder = new StringBuilder( );
        for ( DataSource dataSource : getDataSources( ) )
        {
            if ( ( dataSource.usesFullIndexingDaemon( ) || !bDaemon ) )
            {
                process( dataSource, bReset );
                builder.append( dataSource.getIndexingStatus( ).getSbLogs( ).toString( ) ).append( "\n" );
            }
        }
        return builder.toString( );
    }

    /**
     * Return elastic connection
     **/
    public static Elastic getElastic( )
    {
        Elastic elastic = null;
        if ( StringUtils.isNotEmpty( SERVER_LOGIN ) && StringUtils.isNotEmpty( SERVEUR_PWD ) )
        {
            elastic = new Elastic( SERVER_URL, SERVER_LOGIN, SERVEUR_PWD );
        }
        else
        {
            elastic = new Elastic( SERVER_URL );
        }
        return elastic;
    }

    /**
     * Return the mappings associated to a data source
     * 
     * @param dataSource
     *            The data source
     * @return The mappings string as JSON
     */
    private static String getMappings( DataSource dataSource )
    {
        if ( dataSource.getMappings( ) != null )
        {
            // Datasource prodided mappings
            return dataSource.getMappings( );
        }
        if ( dataSource.isLocalizable( ) )
        {
            // Timestamp and location mappings
            return DataSourceUtils.TIMESTAMP_AND_LOCATION_MAPPINGS;
        }
        // Default timestamp mappings
        return DataSourceUtils.TIMESTAMP_MAPPINGS;
    }

    /**
     * Complete the data source with the external attributes and set elastic docuement id
     * 
     * @param dataSource
     *            the data source
     * @param dataObject
     *            the data object
     */
    public static void completeDataObjectWithFullData( DataSource dataSource, DataObject dataObject )
    {
        dataObject.setId( getIdDocument( dataSource.getId( ), dataObject.getId( ) ) );
        provideExternalAttributes( dataSource, dataObject );
    }

    /**
     * Complete the data source with the external attributes and set elastic docuement id
     * 
     * @param dataSource
     *            the data source
     * @param dataObjectList
     *            the data object list
     */
    public static void completeDataObjectWithFullData( DataSource dataSource, List<DataObject> dataObjectList )
    {
        for ( DataObject dataObject : dataObjectList )
        {
            dataObject.setId( getIdDocument( dataSource.getId( ), dataObject.getId( ) ) );
        }
        provideExternalAttributes( dataSource, dataObjectList );
    }

    /**
     * Return the unique id of the elastic document
     * 
     * @param strIdDataSource
     *            the data source id
     * @param strIdDataObject
     *            the data object id
     */
    public static String getIdDocument( String strIdDataSource, String strIdDataObject )
    {
        return DataSourceUtils.PREFIX_DATA_OBJECT_ID + strIdDataSource + "_" + strIdDataObject;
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
        List<DataObject> listBatch = new ArrayList<>( );
        int nCount = 0;
        BulkRequest br;
        while ( iterateDataObjects.hasNext( ) )
        {
            DataObject dataObject = iterateDataObjects.next( );
            listBatch.add( dataObject );
            nCount++;
            if ( ( listBatch.size( ) == dataSource.getBatchSize( ) ) || !iterateDataObjects.hasNext( ) )
            {
                completeDataObjectWithFullData( dataSource, listBatch );
                br = new BulkRequest( );
                for ( DataObject batchObject : listBatch )
                {
                    br.addAction( new IndexSubRequest( batchObject.getId( ) ), batchObject );
                }
                if ( elastic == null )
                {
                    elastic = getElastic( );
                }
                BulkResult result = BulkResult.read( elastic.createByBulk( dataSource.getTargetIndexName( ), br ) );
                result.logRefusals( dataSource );
                if ( result.isTemporary( ) )
                {
                    throw new ElasticClientException( "ElasticData : Elasticsearch could not take all the documents of the bulk request", null );
                }
                nCount -= result.getRefusedDocuments( ).size( );
                listBatch.clear( );
            }
            updateIndexingStatus( dataSource, nCount );
        }
        LOGGER.debug( "ElasticData indexing : completed for {} documents of DataSource: {}", nCount,  dataSource.getName( ) );

        return nCount;
    }

    /**
     * Provide external attributes for the DataSource
     * 
     * @param dataSource
     *            the data source
     */
    private static void provideExternalAttributes( DataSource dataSource, DataObject dataObject )
    {
        for ( IDataSourceExternalAttributesProvider provider : dataSource.getExternalAttributesProvider( ) )
        {
            provider.provideAttributes( dataObject );
        }
    }

    /**
     * Provide external attributes for the DataSource
     * 
     * @param dataSource
     *            the data source
     * @param listDataObject
     *            list of data objects
     */
    private static void provideExternalAttributes( DataSource dataSource, List<DataObject> listDataObject )
    {
        for ( IDataSourceExternalAttributesProvider provider : dataSource.getExternalAttributesProvider( ) )
        {
            provider.provideAttributes( listDataObject );
        }
    }

    /**
     * Update indexing status of the datasource
     * 
     * @param dataSource
     *            the data source
     * @param nCount
     *            the count of objects processed
     */
    public static void updateIndexingStatus( DataSource dataSource, int nCount )
    {
        if ( dataSource.getIndexingStatus( ).getNbTotalObj( ) < nCount )
        {
            dataSource.getIndexingStatus( ).setnNbTotalObj( nCount );
        }
        dataSource.getIndexingStatus( ).setCurrentNbIndexedObj( nCount );
    }

}
