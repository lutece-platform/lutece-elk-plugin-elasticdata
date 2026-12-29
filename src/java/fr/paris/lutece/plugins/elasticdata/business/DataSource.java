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
package fr.paris.lutece.plugins.elasticdata.business;

import java.util.Collection;
import java.util.Iterator;
import java.util.List;

import fr.paris.lutece.plugins.elasticdata.service.IndexingStatus;
import fr.paris.lutece.portal.service.util.AppPropertiesService;

/**
 * DataSource the dataObject type
 */
public interface DataSource
{
    public static final String PROPERTY_BULK_BATCH_SIZE = "elasticdata.bulk_batch_size";
    public static final int BATCH_SIZE = AppPropertiesService.getPropertyInt( PROPERTY_BULK_BATCH_SIZE, 10000 );

    /**
     * The Data Source Id
     *
     * @return The Id
     */
    String getId( );

    /**
     * The Data Source name
     *
     * @return The name
     */
    String getName( );

    /**
     * The target index name to be created
     *
     * @return The index name
     */
    String getTargetIndexName( );

    /**
     * Get the business id of all the data objects to fetch
     * 
     * @return collection of id of all the data objects of the datasource
     */
    List<String> getIdDataObjects( );

    /**
     * Get the full data objects from given list of ids. A resource that no longer exists or that is not to be indexed is left out. A failure of the reading
     * must be thrown, never given as an empty or partial list.
     * 
     * @param listIdDataObjects
     * @return the collection of the data objects corresponsing to given list of id objects.
     */
    List<DataObject> getDataObjects( List<String> listIdDataObjects );

    /**
     * An iterator of data object
     *
     * @return an Iterator
     */

    Iterator<DataObject> getDataObjectsIterator( );

    /**
     * An iterator of data object from a list of data objects identifiers
     *
     * @return an Iterator
     */

    Iterator<DataObject> getDataObjectsIterator( List<String> listIdDataObjects );

    /**
     * Tells if the incremental indexing removes from the index the resources that {@link #getDataObjects(List)} leaves out. A data source returns true only if
     * it keeps these three rules, otherwise documents would be missing in the index:
     * <ul>
     * <li>a resource is queued only after the commit of its data (see TransactionManager.runAfterCommit),</li>
     * <li>each resource to index gives an object that has the identifier that was asked for; other objects may be added, a history for example,</li>
     * <li>a failure of the reading is thrown.</li>
     * </ul>
     *
     * @return true if the document of a resource left out is removed, false by default: the resource then stays in the queue, with a warning
     */
    default boolean removesResourcesLeftOut( )
    {
        return false;
    }

    /**
     * Gives the query of the documents that depend on resources and that have their own identifier, a history for example. They are removed from the index with
     * the document of their resource. The query may also find documents of other sites that share the index: only the documents whose identifier starts with
     * the name of this site and the identifier of this data source are removed. The query must be valid: a refusal of the server (status 400) is taken for a
     * server older than Elasticsearch 7.12, and the documents that depend on the resources then stay in the index, with an error in the logs.
     *
     * @param listIdResource
     *            the identifiers of the resources to remove
     * @return an Elasticsearch query as JSON, without the "query" key, or null when there is no such document
     */
    default String getLinkedDocumentsQuery( List<String> listIdResource )
    {
        return null;
    }

    /**
     * Returns the BatchSize
     *
     * @return The BatchSize
     */
    default int getBatchSize( )
    {
        return BATCH_SIZE;
    }

    /**
     * Get specific mappings for the Data Source
     * 
     * @return The mappings as JSON
     */
    String getMappings( );

    /**
     * Contains Geo Point
     * 
     * @return true if localizable
     */
    boolean isLocalizable( );

    /**
     * Uses the full indexing daemon
     * 
     * @return true if the datasource should be fully indexed by the daemon
     */
    boolean usesFullIndexingDaemon( );

    /**
     * Get the external providers of attributes for DataSources
     * 
     * @return the list of DataSourceAttributesProvider
     */
    Collection<IDataSourceExternalAttributesProvider> getExternalAttributesProvider( );

    /**
     * return the IndexingStatus of this datasource
     * 
     * @return IndexingStatus the Indexing status
     */
    IndexingStatus getIndexingStatus( );

}
