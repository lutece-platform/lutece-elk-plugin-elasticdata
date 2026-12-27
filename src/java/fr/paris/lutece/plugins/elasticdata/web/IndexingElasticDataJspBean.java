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
package fr.paris.lutece.plugins.elasticdata.web;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import fr.paris.lutece.plugins.elasticdata.business.DataSource;
import fr.paris.lutece.plugins.elasticdata.service.DataSourceService;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import fr.paris.lutece.portal.util.mvc.admin.MVCAdminJspBean;
import fr.paris.lutece.portal.util.mvc.admin.annotations.Controller;
import fr.paris.lutece.portal.util.mvc.commons.annotations.ResponseBody;
import fr.paris.lutece.portal.util.mvc.commons.annotations.View;
import jakarta.enterprise.context.RequestScoped;
import jakarta.inject.Named;
import jakarta.servlet.http.HttpServletRequest;
import org.apache.commons.lang3.StringUtils;

/**
 * Indexing status of a data source, polled as JSON by the progress bars of the elasticdata page and of the Kibana dashboards
 * (IndexingElasticData.jsp). This controller has no action: the indexing and the indexer actions are only run by ManageElasticDataJspBean
 * (ManageElasticData.jsp), whose actions require a security token.
 */
@RequestScoped
@Named
@Controller( controllerJsp = "IndexingElasticData.jsp", controllerPath = "jsp/admin/plugins/elasticdata/", right = "ELASTICDATA_MANAGEMENT", securityTokenEnabled = true )
public class IndexingElasticDataJspBean extends MVCAdminJspBean
{
    private static final Logger LOGGER = LogManager.getLogger( );
    private static final long serialVersionUID = 1L;

    private static final String VIEW_CHECK_INDEX_STATUS = "checkIndexStatus";
    private static final String PARAMETER_DATA_SOURCE = "data_source";
    private static final String JSON_EMPTY_STATUS = "{}";
    private static final ObjectMapper MAPPER = new ObjectMapper( );

    /**
     * Gets the indexing status of a given data source, read by the progress bars
     *
     * @param request
     *            The HTTP request
     * @return the JSON status of the data source
     */
    @View( value = VIEW_CHECK_INDEX_STATUS, defaultView = true )
    @ResponseBody
    public String getCheckIndexStatus( HttpServletRequest request )
    {
        return getJsonStatus( request.getParameter( PARAMETER_DATA_SOURCE ) );
    }

    /**
     * Get Json status of given data source id, an empty JSON object when the data source is unknown (polled by the page with any id)
     *
     * @param strDataSourceId
     *            the data source id
     * @return JsonStatus of given datasource id
     */
    static String getJsonStatus( String strDataSourceId )
    {
        DataSource dataSource = DataSourceService.getDataSource( strDataSourceId );
        if ( dataSource == null )
        {
            LOGGER.debug( "Index status requested for an unknown data source" );
            return JSON_EMPTY_STATUS;
        }
        try
        {
            return MAPPER.writeValueAsString( dataSource.getIndexingStatus( ) );
        }
        catch( JsonProcessingException e )
        {
            LOGGER.error( "Unable to serialize index status", e );
            return StringUtils.EMPTY;
        }
    }
}
