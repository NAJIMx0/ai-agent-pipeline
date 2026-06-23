# Inventory API

## Setup Instructions

1. Clone the repository
2. Run `npm install` to install dependencies
3. Create a `.env` file by copying the `.env.example` file and update the environment variables as needed
4. Run `npx sequelize db:migrate` to create the database tables
5. Run `npm start` to start the server

## API Endpoints

* `GET /stock`: Retrieve all stocks
* `POST /stock`: Create a new stock
* `PUT /stock/:id`: Update a stock
* `DELETE /stock/:id`: Delete a stock