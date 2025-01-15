package cli

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/amir20/dozzle/internal/docker"
	docker_support "github.com/amir20/dozzle/internal/support/docker"
	"github.com/rs/zerolog/log"
	"github.com/samber/lo"
)

func CreateMultiHostService(embeddedCerts embed.FS, args Args) (docker.Client, *docker_support.MultiHostService) {
	var clients []docker_support.ClientService
	if len(args.RemoteHost) > 0 {
		log.Info().Msg(`Consider using Dozzle's remote agent to manage remote hosts. See https://dozzle.dev/guide/agent for more information`)
	}

	for _, remoteHost := range args.RemoteHost {
		host, err := docker.ParseConnection(remoteHost)
		if err != nil {
			log.Fatal().Err(err).Interface("host", remoteHost).Msg("Could not parse remote host")
		}

		log.Info().Interface("host", host).Msg("Adding remote host")
		if client, err := docker.NewRemoteClient(host); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), args.Timeout)
			defer cancel()
			if _, err := client.ListContainers(ctx, args.Filter); err == nil {
				clients = append(clients, docker_support.NewDockerClientService(client, args.Filter))
			} else {
				log.Warn().Err(err).Interface("host", host).Msg("Could not connect to remote host")
			}
		} else {
			log.Warn().Err(err).Interface("host", host).Msg("Could not create remote client")
		}
	}

	localClient, err := docker.NewLocalClient(args.Hostname)
	if err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), args.Timeout)
		defer cancel()
		_, err := localClient.ListContainers(ctx, args.Filter)
		if err != nil {
			log.Debug().Err(err).Msg("Could not connect to local Docker Engine")
		} else {
			log.Debug().Msg("Adding local Docker Engine")
			clients = append(clients, docker_support.NewDockerClientService(localClient, args.Filter))
		}
	}

	certs, err := ReadCertificates(embeddedCerts)
	if err != nil {
		log.Fatal().Err(err).Msg("Could not read certificates")
	}

	clientManager := docker_support.NewRetriableClientManager(args.RemoteAgent, args.Timeout, certs, clients...)
	syncAgentsFromOctoAPIServer(clientManager, args)
	return localClient, docker_support.NewMultiHostService(clientManager, args.Timeout)
}

func syncAgentsFromOctoAPIServer(clientManager *docker_support.RetriableClientManager, args Args) {
	go func() {
		for {
			log.Debug().Msg("Syncing agents from octo-apiserver")
			time.Sleep(time.Duration(args.AgentSyncInterval) * time.Second)

			url, err := url.JoinPath(args.OctoAPIServerURL, "/api/v1/agents/dozzle-agents")
			if err != nil {
				log.Error().Err(err).Msg("Error creating url for octo-apiserver")
				continue
			}
			currentAgents, err := fetchAgentsFromOctoAPIServer(url, args.OctoAPIServerUsername, args.OctoAPIServerPassword)
			if err != nil {
				log.Error().Err(err).Msg("Error fetching agents from octo-apiserver")
				continue
			}
			if len(currentAgents) == 0 {
				log.Info().Msg("Not fetching any agents from octo-apiserver")
				continue
			}

			existedAgents := clientManager.ListAgents()
			agentsToCreate, agentsToDelete := lo.Difference(currentAgents, existedAgents)
			clientManager.Create(agentsToCreate)
			clientManager.Delete(agentsToDelete)
		}
	}()
}

type agentResponse struct {
	ErrorCode int      `json:"error_code"`
	Message   string   `json:"message"`
	Data      []string `json:"data"`
}

func fetchAgentsFromOctoAPIServer(url string, username string, password string) ([]string, error) {
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		log.Error().Err(err).Msg("Error creating request to octo-apiserver")
		return nil, err
	}

	req.Header.Set("Content-Type", "application/json")
	req.SetBasicAuth(username, password)

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		log.Error().Err(err).Msg("Error sending request to octo-apiserver")
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		log.Error().Int("status_code", resp.StatusCode).Msg("Unexpected status code from octo-apiserver")
		return nil, err
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Error().Err(err).Msg("Error reading response body from octo-apiserver")
		return nil, err
	}

	var agentResponse agentResponse
	err = json.Unmarshal(body, &agentResponse)
	if err != nil {
		log.Error().Err(err).Msg("Error unmarshalling response from octo-apiserver")
		return nil, err
	}

	if agentResponse.ErrorCode != 0 {
		log.Error().Err(errors.New(agentResponse.Message)).Msg("Error from octo-apiserver")
		return nil, err
	}

	return agentResponse.Data, nil
}
