# Inventory Manager API

## Setup Instructions

1. Clone the repository
2. Run `npm install` to install dependencies
3. Create a `.env` file and add your database credentials and JWT secret
4. Run `npx sequelize db:migrate` to create the database tables
5. Run `npm start` to start the server

## API Endpoints

* `GET /stocks`: Fetch all stocks
* `POST /stocks`: Create a new stock
* `PUT /stocks/:id`: Update a stock
* `DELETE /stocks/:id`: Delete a stock